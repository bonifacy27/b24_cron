<?php
/**
 * Синхронизирует UF_MAIN_OFFICE активных пользователей по строке UF_CABINET.
 *
 * Запись для /etc/cron.d на сервере Битрикс (понедельник, 03:30 МСК):
 * CRON_TZ=Europe/Moscow
 * 30 3 * * 1 bitrix /usr/bin/php /home/bitrix/www/local/cron/sync_user_main_office.php >> /home/bitrix/www/upload/logs/sync_user_main_office.log 2>&1
 *
 * Проверка без записи в Битрикс:
 * runuser -u bitrix -- /usr/bin/php /home/bitrix/www/local/cron/sync_user_main_office.php --dry-run
 */

const OFFICE_BY_CABINET = [
    'Московский' => 31,
    'Рентгена' => 30,
    'Новоладожская' => 1713,
];
const OTHER_OFFICE = 53;

function mainOfficeForCabinet(string $cabinet): ?int
{
    if (preg_match('/^\s*$/uD', $cabinet) === 1) {
        return null;
    }

    foreach (OFFICE_BY_CABINET as $keyword => $officeId) {
        if (preg_match('/' . $keyword . '/iu', $cabinet) === 1) {
            return $officeId;
        }
    }

    return OTHER_OFFICE;
}

function mainOfficeLog(string $message): void
{
    fwrite(STDOUT, '[' . date('Y-m-d H:i:s') . '] ' . $message . PHP_EOL);
}

if (PHP_SAPI !== 'cli') {
    http_response_code(403);
    exit(1);
}

$dryRun = in_array('--dry-run', $argv, true);
$_SERVER['DOCUMENT_ROOT'] = '/home/bitrix/www';
$DOCUMENT_ROOT = $_SERVER['DOCUMENT_ROOT'];

define('NO_KEEP_STATISTIC', true);
define('NOT_CHECK_PERMISSIONS', true);
define('BX_NO_ACCELERATOR_RESET', true);
define('BX_CRONTAB', true);

$lock = null;
try {
    $lock = fopen($DOCUMENT_ROOT . '/upload/logs/sync_user_main_office.lock', 'c');
    if ($lock === false || !flock($lock, LOCK_EX | LOCK_NB)) {
        throw new RuntimeException('Не удалось получить блокировку запуска.');
    }

    require_once $DOCUMENT_ROOT . '/bitrix/modules/main/include/prolog_before.php';

    foreach (['UF_CABINET' => 'string', 'UF_MAIN_OFFICE' => 'enumeration'] as $fieldName => $type) {
        $field = CUserTypeEntity::GetList([], ['ENTITY_ID' => 'USER', 'FIELD_NAME' => $fieldName])->Fetch();
        if (!$field || $field['USER_TYPE_ID'] !== $type || $field['MULTIPLE'] !== 'N') {
            throw new RuntimeException("Проверьте тип и одиночность поля {$fieldName}.");
        }
    }

    $by = 'ID';
    $order = 'ASC';
    $users = CUser::GetList($by, $order, ['ACTIVE' => 'Y'], [
        'FIELDS' => ['ID', 'ACTIVE'],
        'SELECT' => ['UF_CABINET', 'UF_MAIN_OFFICE'],
    ]);

    $user = new CUser();
    $processed = 0;
    $changed = 0;
    $errors = 0;
    while ($row = $users->Fetch()) {
        if ($row['ACTIVE'] !== 'Y') {
            continue;
        }

        ++$processed;
        $userId = (int)$row['ID'];
        $targetOffice = mainOfficeForCabinet((string)$row['UF_CABINET']);
        $currentOffice = (int)$row['UF_MAIN_OFFICE'];
        if ($currentOffice === ($targetOffice ?? 0)) {
            continue;
        }

        if (!$dryRun && !$user->Update($userId, ['UF_MAIN_OFFICE' => $targetOffice ?? false])) {
            ++$errors;
            mainOfficeLog("ERROR user ID={$userId} " . $user->LAST_ERROR);
            continue;
        }

        ++$changed;
        $action = $dryRun ? 'DRY-RUN' : 'UPDATE';
        $old = $currentOffice ?: 'empty';
        $new = $targetOffice ?? 'empty';
        mainOfficeLog("{$action} user ID={$userId} UF_MAIN_OFFICE {$old} -> {$new}");
    }

    $mode = $dryRun ? 'DRY-RUN' : 'SYNC';
    mainOfficeLog("{$mode} processed={$processed}, changes={$changed}, errors={$errors}");
    $exitCode = $errors > 0 ? 1 : 0;
} catch (Throwable $exception) {
    mainOfficeLog('FATAL ' . $exception->getMessage());
    $exitCode = 1;
} finally {
    if (is_resource($lock)) {
        fclose($lock);
    }
}

exit($exitCode);
