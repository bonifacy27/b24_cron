<?php
/**
 * Связывает анкеты новых сотрудников НСК с учётными записями Битрикс24.
 * /etc/cron.d, каждые три часа по часовому поясу cron:
 * 0 0,3,6,9,12,15,18,21 * * * bitrix /usr/bin/php /home/bitrix/www/local/cron/sync_new_employee_accounts.php >> /home/bitrix/www/upload/logs/sync_new_employee_accounts.log 2>&1
 * Проверка от root без изменений:
 * runuser -u bitrix -- /usr/bin/php /home/bitrix/www/local/cron/sync_new_employee_accounts.php --dry-run
 */

use Bitrix\Main\Loader;
use Bitrix\Main\UserTable;

const STAFF_LIST = 196;
const NSK_ORGANIZATION = 3197820;
const ACCOUNT_FOUND_STATUS = 727;
const EXCLUDED_STATUSES = [693, 694, 6207, 7393];
const OFFICE_IDS = [
    3453455 => null, // Заполнить ID значения UF_MAIN_OFFICE для Емельяново.
    3344467 => null, // Заполнить ID значения UF_MAIN_OFFICE для Москвы.
    2917950 => 53,
    2917949 => 1713,
    2917948 => 30,
    2917947 => 31,
];
// Первая позиция — UF_WORK_BEGIN, вторая — UF_FLOAT_HOUR_HL.
// false очищает гибкий час для фиксированного графика. null требует настройки.
const WORK_SCHEDULES = [
    2927361 => [42, false], // 09:00
    2927362 => [43, false], // 10:00
    2927363 => [43, false], // 11:00, по прежнему бизнес-процессу
    3318276 => [null, false], // 08:00 и 20:00: указать значение UF_WORK_BEGIN для сменного графика.
    2927364 => [42, 1], // Гибкий час 09:00–10:00
    2927365 => [43, null], // Указать ID строки UF_FLOAT_HOUR_HL для 10:00–11:00.
];

function newEmployeeLog(string $message): void
{
    fwrite(STDOUT, '[' . date('Y-m-d H:i:s') . '] ' . $message . PHP_EOL);
}

function adjacentMonth(DateTimeImmutable $today, string $offset): string
{
    $month = $today->modify('first day of this month')->modify($offset);
    return $month->format('Y-m-') . sprintf('%02d', min((int)$today->format('j'), (int)$month->format('t')));
}

function hiringDate(string $value): ?string
{
    foreach (['Y-m-d', 'd.m.Y'] as $format) {
        $date = DateTimeImmutable::createFromFormat('!' . $format, $value);
        if ($date && $date->format($format) === $value) {
            return $date->format('Y-m-d');
        }
    }
    return null;
}

function staffProperties(int $cardId): array
{
    $result = CIBlockElement::GetProperty(STAFF_LIST, $cardId, ['value_id' => 'asc']);
    $properties = [];
    $needed = [951, 952, 953, 954, 963, 969, 972, 999, 1420, 1623, 2861];
    while ($row = $result->Fetch()) {
        $id = (int)$row['ID'];
        if (in_array($id, $needed, true)) {
            $properties[$id][] = $row;
        }
    }
    return $properties;
}

function staffValue(array $properties, int $id): string
{
    $values = array_values(array_filter(array_column($properties[$id] ?? [], 'VALUE'), static function ($value) {
        return $value !== null && $value !== false && $value !== '';
    }));
    if (count($values) > 1) {
        throw new RuntimeException("В свойстве {$id} несколько значений.");
    }
    return trim((string)($values[0] ?? ''));
}

function employeeAccount(array $properties): int
{
    $name = [
        'LAST_NAME' => staffValue($properties, 951),
        'NAME' => staffValue($properties, 952),
        'SECOND_NAME' => staffValue($properties, 953),
    ];
    if ($name['LAST_NAME'] === '' || $name['NAME'] === '') {
        throw new RuntimeException('В анкете отсутствует фамилия или имя.');
    }

    $filter = [
        '=LAST_NAME' => $name['LAST_NAME'],
        '=NAME' => $name['NAME'],
    ];
    if ($name['SECOND_NAME'] === '') {
        $filter[] = ['LOGIC' => 'OR', ['=SECOND_NAME' => null], ['=SECOND_NAME' => '']];
    } else {
        $filter['=SECOND_NAME'] = $name['SECOND_NAME'];
    }

    $matches = UserTable::getList(['select' => ['ID'], 'filter' => $filter, 'limit' => 2]);
    $account = $matches->fetch();
    if (!$account) {
        throw new RuntimeException('Учётная запись по ФИО не найдена.');
    }
    if ($matches->fetch()) {
        throw new RuntimeException('По ФИО найдено несколько учётных записей.');
    }
    return (int)$account['ID'];
}

function employeeProfile(array $properties): array
{
    $fields = ['UF_PLANNING_PERIOD' => 1932, 'UF_COMPANY' => 26];
    $office = staffValue($properties, 1420);
    if ($office !== '') {
        if (!isset(OFFICE_IDS[$office])) {
            throw new RuntimeException("Для офиса {$office} укажите ID в OFFICE_IDS.");
        }
        $fields['UF_MAIN_OFFICE'] = OFFICE_IDS[$office];
    }
    $schedule = staffValue($properties, 1623);
    if ($schedule !== '') {
        [$begin, $floating] = WORK_SCHEDULES[$schedule] ?? [null, null];
        if ($begin === null || $floating === null) {
            throw new RuntimeException("Для графика {$schedule} заполните WORK_SCHEDULES.");
        }
        $fields['UF_WORK_BEGIN'] = $begin;
        $fields['UF_FLOAT_HOUR_HL'] = $floating;
    }
    return $fields;
}

function employeePhoto(int $photoId, ?string &$temporaryFile): array
{
    $photo = CFile::MakeFileArray($photoId);
    $source = $photo['tmp_name'] ?? '';
    $size = $source !== '' && is_file($source) ? @getimagesize($source) : false;
    if (!$size || $size[0] < 1 || $size[1] < 1
        || !in_array($size[2], [IMAGETYPE_JPEG, IMAGETYPE_PNG, IMAGETYPE_GIF], true)) {
        throw new RuntimeException("Фото {$photoId} должно быть доступным изображением JPEG, PNG или GIF.");
    }
    if ($size[0] <= 800 && $size[1] <= 1024) {
        return $photo;
    }

    $temporaryFile = tempnam(sys_get_temp_dir(), 'b24-employee-');
    if ($temporaryFile === false) {
        $temporaryFile = null;
        throw new RuntimeException('Не удалось создать временный файл для фото.');
    }
    $destination = $temporaryFile;
    $resized = CFile::ResizeImageFile(
        $source,
        $destination,
        ['width' => 800, 'height' => 1024],
        BX_RESIZE_IMAGE_PROPORTIONAL
    );
    if ($destination !== $temporaryFile) {
        unlink($temporaryFile);
        $temporaryFile = $destination;
    }
    $result = $resized && is_file($destination) ? @getimagesize($destination) : false;
    if (!$result || $result[0] > 800 || $result[1] > 1024) {
        throw new RuntimeException("Не удалось уменьшить фото {$photoId} до 800×1024.");
    }
    $file = CFile::MakeFileArray($destination);
    if (empty($file['tmp_name'])) {
        throw new RuntimeException("Не удалось подготовить уменьшенное фото {$photoId}.");
    }
    $file['name'] = $photo['name'];
    $file['type'] = $result['mime'];
    return $file;
}

function historyContains(array $properties, string $marker): bool
{
    foreach ($properties[2861] ?? [] as $entry) {
        foreach (explode("\n", (string)$entry['VALUE']) as $line) {
            if (strpos($line, $marker . ' ') === 0) {
                return true;
            }
        }
    }
    return false;
}

function saveAccountStatusAndHistory(int $cardId, int $accountId, array $properties, string $message): void
{
    $history = $properties[2861] ?? [];
    if ($history[0]['MULTIPLE'] === 'Y') {
        $newHistory = [];
        foreach ($history as $entry) {
            if ($entry['PROPERTY_VALUE_ID']) {
                $newHistory[$entry['PROPERTY_VALUE_ID']] = [
                    'VALUE' => $entry['VALUE'],
                    'DESCRIPTION' => $entry['DESCRIPTION'],
                ];
            }
        }
        $newHistory['n0'] = ['VALUE' => $message];
    } else {
        $previous = (string)$history[0]['VALUE'];
        $newHistory = ['VALUE' => $previous === '' ? $message : $previous . "\n" . $message,
            'DESCRIPTION' => $history[0]['DESCRIPTION']];
    }

    CIBlockElement::SetPropertyValuesEx($cardId, STAFF_LIST, [
        972 => $accountId,
        999 => ACCOUNT_FOUND_STATUS,
        2861 => $newHistory,
    ]);
}

function syncNewEmployee(int $cardId, array $properties, bool $dryRun): bool
{
    $linkedAccount = staffValue($properties, 972);
    if ($linkedAccount !== '' && historyContains($properties, "[cron:new-employee user={$linkedAccount}]")) {
        return false;
    }

    $accountId = employeeAccount($properties);
    if ($linkedAccount !== '' && $linkedAccount !== (string)$accountId) {
        throw new RuntimeException("В анкете уже указана другая учётная запись {$linkedAccount}.");
    }
    $fields = employeeProfile($properties);
    $photoId = (int)staffValue($properties, 969);
    $temporaryFile = null;
    $recordedValues = [];
    foreach ($fields as $field => $value) {
        $recordedValues[] = $field . '=' . ($value === false ? 'очищено' : $value);
    }
    $marker = "[cron:new-employee user={$accountId}]";
    $history = $properties[2861][0] ?? [];
    if (($history['PROPERTY_TYPE'] ?? '') !== 'S' || !empty($history['USER_TYPE'])) {
        throw new RuntimeException('Свойство истории 2861 должно быть строкой.');
    }

    try {
        if ($photoId > 0) {
            $fields['PERSONAL_PHOTO'] = employeePhoto($photoId, $temporaryFile);
            $recordedValues[] = "PERSONAL_PHOTO=файл анкеты {$photoId}"
                . ($temporaryFile === null ? '' : ' (уменьшен до 800×1024 или меньше)');
        }
        $details = "УЗ {$accountId}, " . implode(', ', $recordedValues);
        if ($dryRun) {
            newEmployeeLog("DRY-RUN анкета {$cardId}, {$details}");
            return true;
        }
        $user = new CUser();
        if (!$user->Update($accountId, $fields)) {
            throw new RuntimeException('Ошибка записи профиля: ' . strip_tags((string)$user->LAST_ERROR));
        }
        saveAccountStatusAndHistory($cardId, $accountId, $properties, $marker . ' ' . date('d.m.Y H:i:s') . ' ' . $details);

        $saved = staffProperties($cardId);
        $status = $saved[999][0] ?? [];
        $statusId = (int)($status['VALUE_ENUM_ID'] ?? $status['VALUE'] ?? 0);
        if (staffValue($saved, 972) !== (string)$accountId
            || $statusId !== ACCOUNT_FOUND_STATUS
            || !historyContains($saved, $marker)) {
            throw new RuntimeException('Профиль обновлён, запись связи, статуса или истории не подтверждена.');
        }
        newEmployeeLog("OK анкета {$cardId}, {$details}");
        return true;
    } finally {
        if ($temporaryFile !== null && is_file($temporaryFile)) {
            unlink($temporaryFile);
        }
    }
}

function runNewEmployeeSync(bool $dryRun): int
{
    $lock = null;
    try {
        if (!$dryRun) {
            $lockPath = $_SERVER['DOCUMENT_ROOT'] . '/upload/logs/sync_new_employee_accounts.lock';
            error_clear_last();
            $lock = @fopen($lockPath, 'c');
            if ($lock === false) {
                $reason = error_get_last()['message'] ?? 'причина неизвестна';
                throw new RuntimeException("Не удалось открыть файл блокировки {$lockPath}: {$reason}");
            }
            if (!flock($lock, LOCK_EX | LOCK_NB, $wouldBlock)) {
                if (!$wouldBlock) {
                    throw new RuntimeException("Не удалось установить блокировку {$lockPath}.");
                }
                newEmployeeLog('Предыдущий запуск ещё выполняется.');
                return 0;
            }
        }
        if (!Loader::includeModule('iblock')) {
            throw new RuntimeException('Модуль iblock недоступен.');
        }

        date_default_timezone_set('Europe/Moscow');
        $today = new DateTimeImmutable('today');
        $from = adjacentMonth($today, '-1 month');
        $to = adjacentMonth($today, '+1 month');
        $cards = CIBlockElement::GetList(['ID' => 'ASC'], [
            'IBLOCK_ID' => STAFF_LIST,
            'PROPERTY_1835' => NSK_ORGANIZATION,
        ], false, false, ['ID']);
        $eligible = $processed = $errors = 0;
        while ($card = $cards->Fetch()) {
            $cardId = (int)$card['ID'];
            try {
                $properties = staffProperties($cardId);
                foreach ($properties[954] ?? [] as $status) {
                    if (in_array((int)$status['VALUE'], EXCLUDED_STATUSES, true)) {
                        continue 2;
                    }
                }
                $date = hiringDate(staffValue($properties, 963));
                if ($date === null || $date < $from || $date > $to) {
                    continue;
                }
                ++$eligible;
                if (syncNewEmployee($cardId, $properties, $dryRun)) {
                    ++$processed;
                }
            } catch (Throwable $error) {
                ++$errors;
                newEmployeeLog("ERROR анкета {$cardId}: " . str_replace(["\r", "\n"], ' ', $error->getMessage()));
            }
        }
        newEmployeeLog("DONE период {$from}–{$to}, подходящих {$eligible}, обработано {$processed}, ошибок {$errors}"
            . ($dryRun ? ' (dry-run)' : ''));
        return $errors > 0 ? 2 : 0;
    } finally {
        if (is_resource($lock)) {
            fclose($lock);
        }
    }
}

if (PHP_SAPI !== 'cli') {
    http_response_code(404);
    exit;
}
try {
    $_SERVER['DOCUMENT_ROOT'] = '/home/bitrix/www';
    $DOCUMENT_ROOT = $_SERVER['DOCUMENT_ROOT'];
    define('NO_KEEP_STATISTIC', true);
    define('NOT_CHECK_PERMISSIONS', true);
    define('BX_NO_ACCELERATOR_RESET', true);
    define('BX_CRONTAB', true);

    require_once $DOCUMENT_ROOT . '/bitrix/modules/main/include/prolog_before.php';
    exit(runNewEmployeeSync(in_array('--dry-run', $argv, true)));
} catch (Throwable $error) {
    newEmployeeLog('FATAL: ' . $error->getMessage());
    exit(1);
}
