package ydb.readrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import tech.ydb.common.transaction.TxMode;
import tech.ydb.core.Status;
import tech.ydb.core.StatusCode;
import tech.ydb.core.UnexpectedResultException;
import tech.ydb.auth.iam.CloudAuthHelper;
import tech.ydb.core.auth.StaticCredentials;
import tech.ydb.core.grpc.GrpcTransport;
import tech.ydb.core.grpc.GrpcTransportBuilder;
import tech.ydb.core.impl.SingleChannelTransport;
import tech.ydb.query.QueryClient;
import tech.ydb.query.tools.QueryReader;
import tech.ydb.query.tools.SessionRetryContext;
import tech.ydb.table.TableClient;
import tech.ydb.table.query.Params;
import tech.ydb.table.result.ResultSetReader;
import tech.ydb.table.settings.ReadRowsSettings;
import tech.ydb.table.values.ListValue;
import tech.ydb.table.values.PrimitiveValue;
import tech.ydb.table.values.StructValue;
import tech.ydb.table.values.Value;

/**
 * Порт ydb-read-rows.py на YDB Java SDK.
 * https://github.com/ydb-platform/ydb-java-sdk
 *
 * <pre>
 * mvn -q compile exec:java -Dexec.args="-d /Root/testdb -e grpc://localhost:2136"
 * mvn -q compile exec:java -Dexec.args="-d /terttu1/db1 -e grpcs://host:2135 --ca-file ca.pem"
 * </pre>
 *
 * Ключ сервисного аккаунта берётся из YDB_SA_FILE.
 * Если заданы и YDB_SA_FILE, и YDB_USER, используется ключ.
 * Иначе логин и пароль берутся из YDB_USER и YDB_PASSWORD.
 * Корневой сертификат: --ca-file или YDB_SSL_ROOT_CERTIFICATES_FILE.
 */
public final class ReadRows {

    private static final String DEFAULT_TABLE = "od_test_table";
    private static final int DEFAULT_RECORDS = 1_000_000;
    private static final int DEFAULT_BATCH = 10_000;
    private static final int DEFAULT_READS = 10_000;
    private static final int WARMUP_READS = 1_000;
    private static final String ALPHABET =
            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

    private ReadRows() {
    }

    public static void main(String[] argv) {
        Args args = Args.parse(argv);
        GrpcTransport transport = null;
        TableClient tableClient = null;
        QueryClient queryClient = null;
        tech.ydb.table.SessionRetryContext tableRetry = null;
        SessionRetryContext queryRetry = null;
        try {
            transport = openTransport(args);
            tableClient = TableClient.newClient(transport).build();
            queryClient = QueryClient.newClient(transport).build();
            tableRetry = tech.ydb.table.SessionRetryContext.create(tableClient).idempotent(true).build();
            queryRetry = SessionRetryContext.create(queryClient).idempotent(true).build();
            System.out.println("Подключение к YDB установлено.");

            String tablePath = joinPath(args.database, args.tableName);
            if (args.dropTable) {
                dropTable(tableRetry, tablePath);
            }
            if (!args.skipSetup) {
                createTable(tableRetry, args.database, args.tableName);
                insertData(tableRetry, tablePath, args.totalRecords, args.batchSize);
            } else {
                System.out.println("Пропущен этап настройки (создание и вставка).");
            }
            readRandom(queryRetry, tableRetry, args.readMode, tablePath, args.readCount, args.totalRecords);
        } catch (RuntimeException ex) {
            System.err.println(ex.getMessage() == null ? ex.toString() : ex.getMessage());
            System.exit(1);
        } finally {
            if (queryClient != null) {
                queryClient.close();
            }
            if (tableClient != null) {
                tableClient.close();
            }
            if (transport != null) {
                transport.close();
                System.out.printf("Соединение с YDB/%s закрыто.%n", args.readMode);
            }
        }
    }

    private static GrpcTransport openTransport(Args args) {
        GrpcTransportBuilder builder = GrpcTransport.forConnectionString(
                connectionString(args.endpoint, args.database));
        builder.withConnectTimeout(Duration.ofSeconds(5));
        builder.withDiscoveryTimeout(Duration.ofSeconds(5));

        String saFile = System.getenv("YDB_SA_FILE");
        if (saFile != null && !saFile.isBlank()) {
            saFile = saFile.trim();
            if (!Files.isRegularFile(Path.of(saFile))) {
                throw new IllegalStateException("Файл ключа сервисного аккаунта не найден: " + saFile);
            }
            System.out.printf("Аутентификация: ключ сервисного аккаунта %s%n", saFile);
            builder.withAuthProvider(CloudAuthHelper.getServiceAccountFileAuthProvider(saFile));
        } else {
            String user = System.getenv("YDB_USER");
            if (user != null && !user.isEmpty()) {
                String password = System.getenv("YDB_PASSWORD");
                System.out.printf("Аутентификация: пользователь %s%n", user);
                builder.withAuthProvider(new StaticCredentials(user, password == null ? "" : password));
            }
        }

        String caFile = args.caFile;
        if (caFile == null || caFile.isBlank()) {
            caFile = System.getenv("YDB_SSL_ROOT_CERTIFICATES_FILE");
        }
        if (caFile != null && !caFile.isBlank()) {
            Path path = Path.of(caFile);
            if (!Files.isRegularFile(path)) {
                throw new IllegalStateException("Файл корневого сертификата не найден: " + caFile);
            }
            byte[] cert;
            try {
                cert = Files.readAllBytes(path);
            } catch (IOException ex) {
                throw new IllegalStateException("Не удалось прочитать сертификат " + caFile, ex);
            }
            System.out.printf("TLS: корневой сертификат %s%n", caFile);
            builder.withSecureConnection(cert);
        } else if (args.endpoint.startsWith("grpcs://")) {
            System.out.println("TLS: сертификат не задан, используется хранилище доверия JVM.");
        }
        if (args.disableDiscovery) {
            System.out.printf("Discovery: отключён, запросы идут только на %s%n", args.endpoint);
            return new SingleChannelTransport(builder);
        }
        System.out.println("Discovery: включён");
        return builder.build();
    }

    private static String connectionString(String endpoint, String database) {
        String ep = endpoint.endsWith("/") ? endpoint.substring(0, endpoint.length() - 1) : endpoint;
        String db = database.startsWith("/") ? database : "/" + database;
        return ep + db;
    }

    private static String joinPath(String database, String tableName) {
        String db = database.endsWith("/") ? database.substring(0, database.length() - 1) : database;
        String table = tableName.startsWith("/") ? tableName.substring(1) : tableName;
        return db + "/" + table;
    }

    private static void dropTable(tech.ydb.table.SessionRetryContext retry, String tablePath) {
        Status status = retry.supplyStatus(session -> session.dropTable(tablePath)).join();
        if (status.isSuccess()) {
            System.out.printf("Таблица %s удалена.%n", tablePath);
            return;
        }
        StatusCode code = status.getCode();
        if (code == StatusCode.SCHEME_ERROR || code == StatusCode.NOT_FOUND) {
            System.out.printf(
                    "Не удалось удалить таблицу %s (возможно, она уже удалена): %s%n", tablePath, status);
            return;
        }
        status.expectSuccess("drop table " + tablePath);
    }

    private static void createTable(
            tech.ydb.table.SessionRetryContext retry, String database, String tableName) {
        String sql = """
                PRAGMA TablePathPrefix("%s");
                CREATE TABLE %s (
                    key Utf8,
                    value Utf8,
                    PRIMARY KEY (key)
                );
                """.formatted(database, tableName);
        long start = System.nanoTime();
        try {
            retry.supplyStatus(session -> session.executeSchemeQuery(sql)).join().expectSuccess();
        } catch (UnexpectedResultException ex) {
            throw new IllegalStateException("Error creating table: " + ex.getStatus(), ex);
        }
        System.out.printf(
                "Этап: Создание таблицы завершено за %.4f сек.%n", secondsSince(start));
    }

    private static void insertData(
            tech.ydb.table.SessionRetryContext retry, String tablePath, int totalRecords, int batchSize) {
        System.out.printf("Начинаю вставку %d записей, по %d за транзакцию...%n", totalRecords, batchSize);
        long start = System.nanoTime();
        int lastReportCount = 0;
        long lastReportTime = start;
        for (int i = 0; i < totalRecords; i += batchSize) {
            int n = Math.min(batchSize, totalRecords - i);
            List<Value<?>> rows = new ArrayList<>(n);
            for (int j = 0; j < n; j++) {
                int idx = i + j;
                rows.add(StructValue.of(
                        "key", PrimitiveValue.newText("key_" + idx),
                        "value", PrimitiveValue.newText(randomString(32))));
            }
            ListValue data = ListValue.of(rows.toArray(Value[]::new));
            retry.supplyStatus(session -> session.executeBulkUpsert(tablePath, data))
                    .join()
                    .expectSuccess("bulk upsert " + tablePath);

            int current = i + n;
            if (current >= lastReportCount + 100_000 || current == totalRecords) {
                long now = System.nanoTime();
                int block = current - lastReportCount;
                double duration = (now - lastReportTime) / 1_000_000_000.0;
                double ms = block > 0 ? duration / block * 1000 : 0;
                System.out.printf(
                        "Вставлено %d из %d. За последние %d записей: %.4f сек (%.6f мс/строка)%n",
                        current, totalRecords, block, duration, ms);
                lastReportCount = current;
                lastReportTime = now;
            }
        }
        double elapsed = secondsSince(start);
        double ms = totalRecords > 0 ? elapsed / totalRecords * 1000 : 0;
        System.out.printf(
                "Этап: Вставка %d строк данных завершена за %.4f сек. (%.6f мс/строка)%n",
                totalRecords, elapsed, ms);
    }

    private static void readRandom(
            SessionRetryContext queryRetry,
            tech.ydb.table.SessionRetryContext tableRetry,
            String mode,
            String tablePath,
            int count,
            int keyRange) {
        String label = switch (mode) {
            case "retries" -> "execute_with_retries";
            case "table" -> "read_table";
            default -> "transaction.execute";
        };
        int upper = Math.max(keyRange, 1);
        String sql = "DECLARE $key AS Utf8; SELECT `value` FROM `" + tablePath + "` WHERE `key` = $key";
        ThreadLocalRandom random = ThreadLocalRandom.current();
        Runnable readOne = () -> {
            String key = "key_" + random.nextInt(upper);
            if ("table".equals(mode)) {
                readRows(tableRetry, tablePath, key);
            } else {
                readQuery(queryRetry, sql, key);
            }
        };
        System.out.printf(
                "Прогрев: %d операций чтения через %s (не входят в измерение)...%n", WARMUP_READS, label);
        for (int i = 0; i < WARMUP_READS; i++) {
            readOne.run();
        }
        System.out.printf("Начинаю чтение %d случайных записей через %s...%n", count, label);
        long start = System.nanoTime();
        for (int i = 0; i < count; i++) {
            readOne.run();
        }
        double elapsed = secondsSince(start);
        double ms = count > 0 ? elapsed / count * 1000 : 0;
        System.out.printf(
                "Этап: Чтение %d записей завершено за %.4f сек. (%.6f мс/чтение)%n", count, elapsed, ms);
    }

    /**
     * Query Service с повторами через {@link SessionRetryContext}.
     * В Java SDK это общий аналог и retry_operation_sync, и execute_with_retries.
     */
    private static void readQuery(SessionRetryContext retry, String sql, String key) {
        Params params = Params.of("$key", PrimitiveValue.newText(key));
        QueryReader reader = retry.supplyResult(session ->
                QueryReader.readFrom(session.createQuery(sql, TxMode.SERIALIZABLE_RW, params)))
                .join()
                .getValue();
        if (reader.getResultSetCount() == 0) {
            return;
        }
        ResultSetReader rs = reader.getResultSet(0);
        if (rs.next()) {
            rs.getColumn("value").getText();
        }
    }

    private static void readRows(tech.ydb.table.SessionRetryContext retry, String tablePath, String key) {
        ReadRowsSettings settings = ReadRowsSettings.newBuilder()
                .addColumn("value")
                .addKey(StructValue.of("key", PrimitiveValue.newText(key)))
                .build();
        ResultSetReader rs = retry.supplyResult(session -> session.readRows(tablePath, settings))
                .join()
                .getValue()
                .getResultSetReader();
        if (rs.next()) {
            rs.getColumn("value").getText();
        }
    }

    private static String randomString(int length) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        char[] chars = new char[length];
        for (int i = 0; i < length; i++) {
            chars[i] = ALPHABET.charAt(random.nextInt(ALPHABET.length()));
        }
        return new String(chars);
    }

    private static double secondsSince(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000_000.0;
    }

    private static final class Args {
        private String database;
        private String endpoint = "grpc://localhost:2136";
        private String caFile;
        private String tableName = DEFAULT_TABLE;
        private boolean dropTable;
        private boolean skipSetup;
        private boolean disableDiscovery;
        private int totalRecords = DEFAULT_RECORDS;
        private int batchSize = DEFAULT_BATCH;
        private int readCount = DEFAULT_READS;
        private String readMode = "execute";

        private static Args parse(String[] argv) {
            Args args = new Args();
            for (int i = 0; i < argv.length; i++) {
                String name = argv[i];
                switch (name) {
                    case "-d", "--database" -> args.database = need(argv, ++i, name);
                    case "-e", "--endpoint" -> args.endpoint = need(argv, ++i, name);
                    case "--ca-file" -> args.caFile = need(argv, ++i, name);
                    case "--table-name" -> args.tableName = need(argv, ++i, name);
                    case "--drop-table" -> args.dropTable = true;
                    case "--skip-setup" -> args.skipSetup = true;
                    case "--disable-discovery" -> args.disableDiscovery = true;
                    case "--total-records" -> args.totalRecords = parseInt(need(argv, ++i, name), name);
                    case "--batch-size" -> args.batchSize = parseInt(need(argv, ++i, name), name);
                    case "--read-count" -> args.readCount = parseInt(need(argv, ++i, name), name);
                    case "--read-mode" -> args.readMode = need(argv, ++i, name);
                    case "-h", "--help" -> {
                        usage();
                        System.exit(0);
                    }
                    default -> fail("Неизвестный аргумент: " + name);
                }
            }
            if (args.database == null || args.database.isEmpty()) {
                usage();
                fail("Нужно указать базу данных (-d / --database)");
            }
            switch (args.readMode) {
                case "execute", "retries", "table" -> {
                }
                default -> fail("Неизвестный режим чтения \"" + args.readMode + "\" (execute, retries, table)");
            }
            if (args.batchSize <= 0 || args.totalRecords < 0 || args.readCount < 0) {
                fail("batch-size должен быть > 0, total-records и read-count — неотрицательными");
            }
            return args;
        }

        private static String need(String[] argv, int index, String name) {
            if (index >= argv.length) {
                fail("Нет значения для " + name);
            }
            return argv[index];
        }

        private static int parseInt(String value, String name) {
            try {
                return Integer.parseInt(value);
            } catch (NumberFormatException ex) {
                fail(name + ": ожидалось целое число, получено " + value);
                return 0;
            }
        }

        private static void usage() {
            System.err.println("""
                    Тест производительности YDB

                      -d, --database       Имя базы данных (/Root/test)
                      -e, --endpoint       endpoint (по умолчанию grpc://localhost:2136; для TLS: grpcs://host:port)
                          --ca-file        PEM корневого сертификата. Иначе YDB_SSL_ROOT_CERTIFICATES_FILE
                          --table-name     Имя таблицы (по умолчанию od_test_table)
                          --drop-table     Удалить таблицу перед началом теста
                          --skip-setup     Пропустить создание таблицы и вставку данных
                          --disable-discovery  Не выполнять Discovery, слать запросы только на --endpoint
                          --total-records  Общее количество записей (по умолчанию 1000000)
                          --batch-size     Размер порции bulk upsert (по умолчанию 10000)
                          --read-count     Количество чтений (по умолчанию 10000)
                          --read-mode      execute, retries или table

                    Ключ сервисного аккаунта: переменная YDB_SA_FILE (приоритетнее логина)
                    Логин и пароль: переменные YDB_USER и YDB_PASSWORD
                    """);
        }

        private static void fail(String message) {
            System.err.println(message);
            System.exit(2);
        }
    }
}
