// Порт ydb-read-rows.py на YDB Go SDK.
// https://github.com/ydb-platform/ydb-go-sdk
//
//	go run . -d /Root/testdb -e grpc://localhost:2136
//	go run . -d /terttu1/db1 -e grpcs://host:2135 --ca-file ca.pem
//
// Ключ сервисного аккаунта берётся из YDB_SA_FILE.
// Если заданы и YDB_SA_FILE, и YDB_USER, используется ключ.
// Иначе логин и пароль берутся из YDB_USER и YDB_PASSWORD.
// Корневой сертификат: --ca-file или YDB_SSL_ROOT_CERTIFICATES_FILE.
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/result/named"
	"github.com/ydb-platform/ydb-go-sdk/v3/types"
	yc "github.com/ydb-platform/ydb-go-yc"
)

const (
	defaultTable   = "od_test_table"
	defaultRecords = 1_000_000
	defaultBatch   = 10_000
	defaultReads   = 10_000
	warmupReads    = 1_000
	alphabet       = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
)

func main() {
	database := flag.String("database", "", "Имя базы данных (/Root/test)")
	flag.StringVar(database, "d", "", "Имя базы данных (/Root/test)")
	endpoint := flag.String("endpoint", "grpc://localhost:2136", "endpoint для YDB (для TLS: grpcs://host:port)")
	flag.StringVar(endpoint, "e", "grpc://localhost:2136", "endpoint для YDB (для TLS: grpcs://host:port)")
	caFile := flag.String("ca-file", "", "PEM корневого сертификата для TLS. Если не задан, берётся YDB_SSL_ROOT_CERTIFICATES_FILE")
	tableName := flag.String("table-name", defaultTable, "Имя таблицы")
	dropTable := flag.Bool("drop-table", false, "Удалить таблицу перед началом теста")
	skipSetup := flag.Bool("skip-setup", false, "Пропустить создание таблицы и вставку данных")
	disableDiscovery := flag.Bool("disable-discovery", false, "Не выполнять Discovery и направлять запросы только на указанный endpoint")
	totalRecords := flag.Int("total-records", defaultRecords, "Общее количество записей")
	batchSize := flag.Int("batch-size", defaultBatch, "Размер транзакции")
	readCount := flag.Int("read-count", defaultReads, "Количество чтений")
	readMode := flag.String("read-mode", "execute", "Режим чтения: execute, retries, table")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Тест производительности YDB\n\n")
		flag.PrintDefaults()
		fmt.Fprintf(os.Stderr, "\nКлюч сервисного аккаунта: переменная YDB_SA_FILE (приоритетнее логина)\n")
		fmt.Fprintf(os.Stderr, "Логин и пароль: переменные YDB_USER и YDB_PASSWORD\n")
	}
	flag.Parse()

	if *database == "" {
		fmt.Fprintln(os.Stderr, "Нужно указать базу данных (-d / --database)")
		flag.Usage()
		os.Exit(2)
	}
	switch *readMode {
	case "execute", "retries", "table":
	default:
		fmt.Fprintf(os.Stderr, "Неизвестный режим чтения %q (execute, retries, table)\n", *readMode)
		os.Exit(2)
	}
	if *batchSize <= 0 || *totalRecords < 0 || *readCount < 0 {
		fmt.Fprintln(os.Stderr, "batch-size должен быть > 0, total-records и read-count — неотрицательными")
		os.Exit(2)
	}

	ctx := context.Background()
	db, err := openDriver(ctx, *endpoint, *database, *caFile, *disableDiscovery)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Подключение к YDB: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = db.Close(closeCtx)
		fmt.Printf("Соединение с YDB/%s закрыто.\n", *readMode)
	}()

	tablePath := joinPath(*database, *tableName)
	fmt.Println("Подключение к YDB установлено.")

	if *dropTable {
		err = db.Table().Do(ctx, func(ctx context.Context, s table.Session) error {
			return s.DropTable(ctx, tablePath)
		})
		if err != nil && !ydb.IsOperationErrorSchemeError(err) && !ydb.IsOperationErrorNotFoundError(err) {
			fmt.Fprintf(os.Stderr, "Не удалось удалить таблицу %s: %v\n", tablePath, err)
			os.Exit(1)
		}
		if err != nil {
			fmt.Printf("Не удалось удалить таблицу %s (возможно, она уже удалена): %v\n", tablePath, err)
		} else {
			fmt.Printf("Таблица %s удалена.\n", tablePath)
		}
	}

	if !*skipSetup {
		if err = createTable(ctx, db, *database, *tableName); err != nil {
			fmt.Fprintf(os.Stderr, "Error creating table: %v\n", err)
			os.Exit(1)
		}
		if err = insertData(ctx, db, tablePath, *totalRecords, *batchSize); err != nil {
			fmt.Fprintf(os.Stderr, "Ошибка вставки: %v\n", err)
			os.Exit(1)
		}
	} else {
		fmt.Println("Пропущен этап настройки (создание и вставка).")
	}

	if err = readRandom(ctx, db, *readMode, tablePath, *readCount, *totalRecords); err != nil {
		fmt.Fprintf(os.Stderr, "Ошибка чтения: %v\n", err)
		os.Exit(1)
	}
}

func openDriver(ctx context.Context, endpoint, database, caFile string, disableDiscovery bool) (*ydb.Driver, error) {
	opts := []ydb.Option{ydb.WithDialTimeout(5 * time.Second)}
	if disableDiscovery {
		fmt.Printf("Discovery: отключён, запросы идут только на %s\n", endpoint)
		opts = append(opts, ydb.WithBalancer(balancers.SingleConn()))
	} else {
		fmt.Println("Discovery: включён")
	}
	if saFile := strings.TrimSpace(os.Getenv("YDB_SA_FILE")); saFile != "" {
		if _, err := os.Stat(saFile); err != nil {
			return nil, fmt.Errorf("файл ключа сервисного аккаунта не найден: %s", saFile)
		}
		fmt.Printf("Аутентификация: ключ сервисного аккаунта %s\n", saFile)
		opts = append(opts, yc.WithServiceAccountKeyFileCredentials(saFile))
	} else if user := os.Getenv("YDB_USER"); user != "" {
		fmt.Printf("Аутентификация: пользователь %s\n", user)
		opts = append(opts, ydb.WithStaticCredentials(user, os.Getenv("YDB_PASSWORD")))
	}
	caFile = strings.TrimSpace(caFile)
	if caFile == "" {
		caFile = os.Getenv("YDB_SSL_ROOT_CERTIFICATES_FILE")
	}
	if caFile != "" {
		if _, err := os.Stat(caFile); err != nil {
			return nil, fmt.Errorf("файл корневого сертификата не найден: %s", caFile)
		}
		fmt.Printf("TLS: корневой сертификат %s\n", caFile)
		opts = append(opts, ydb.WithCertificatesFromFile(caFile))
	} else if strings.HasPrefix(endpoint, "grpcs://") {
		fmt.Println("TLS: сертификат не задан, используется системное хранилище доверия.")
	}
	return ydb.Open(ctx, connectionString(endpoint, database), opts...)
}

func connectionString(endpoint, database string) string {
	endpoint = strings.TrimRight(endpoint, "/")
	if !strings.HasPrefix(database, "/") {
		database = "/" + database
	}
	return endpoint + database
}

func joinPath(database, tableName string) string {
	return strings.TrimRight(database, "/") + "/" + strings.TrimLeft(tableName, "/")
}

func createTable(ctx context.Context, db *ydb.Driver, database, tableName string) error {
	sql := fmt.Sprintf(`
		PRAGMA TablePathPrefix("%s");
		CREATE TABLE %s (
			key Utf8,
			value Utf8,
			PRIMARY KEY (key)
		);
	`, database, tableName)
	start := time.Now()
	err := db.Table().Do(ctx, func(ctx context.Context, s table.Session) error {
		return s.ExecuteSchemeQuery(ctx, sql)
	})
	if err != nil {
		return err
	}
	fmt.Printf("Этап: Создание таблицы завершено за %.4f сек.\n", time.Since(start).Seconds())
	return nil
}

func insertData(ctx context.Context, db *ydb.Driver, tablePath string, totalRecords, batchSize int) error {
	fmt.Printf("Начинаю вставку %d записей, по %d за транзакцию...\n", totalRecords, batchSize)
	start := time.Now()
	lastReportCount := 0
	lastReportTime := start
	for i := 0; i < totalRecords; i += batchSize {
		n := batchSize
		if i+n > totalRecords {
			n = totalRecords - i
		}
		rows := make([]types.Value, 0, n)
		for j := 0; j < n; j++ {
			idx := i + j
			rows = append(rows, types.StructValue(
				types.StructFieldValue("key", types.TextValue(fmt.Sprintf("key_%d", idx))),
				types.StructFieldValue("value", types.TextValue(randomString(32))),
			))
		}
		err := db.Table().BulkUpsert(ctx, tablePath, table.BulkUpsertDataRows(types.ListValue(rows...)))
		if err != nil {
			return err
		}
		current := i + n
		if current >= lastReportCount+100_000 || current == totalRecords {
			now := time.Now()
			block := current - lastReportCount
			duration := now.Sub(lastReportTime).Seconds()
			ms := 0.0
			if block > 0 {
				ms = duration / float64(block) * 1000
			}
			fmt.Printf("Вставлено %d из %d. За последние %d записей: %.4f сек (%.6f мс/строка)\n",
				current, totalRecords, block, duration, ms)
			lastReportCount = current
			lastReportTime = now
		}
	}
	elapsed := time.Since(start).Seconds()
	ms := 0.0
	if totalRecords > 0 {
		ms = elapsed / float64(totalRecords) * 1000
	}
	fmt.Printf("Этап: Вставка %d строк данных завершена за %.4f сек. (%.6f мс/строка)\n",
		totalRecords, elapsed, ms)
	return nil
}

func readRandom(ctx context.Context, db *ydb.Driver, mode, tablePath string, count, keyRange int) error {
	label := map[string]string{
		"execute": "transaction.execute",
		"retries": "execute_with_retries",
		"table":   "read_table",
	}[mode]
	upper := keyRange
	if upper < 1 {
		upper = 1
	}
	readOne := func() error {
		key := fmt.Sprintf("key_%d", rand.IntN(upper))
		switch mode {
		case "retries":
			return readQueryRow(ctx, db, tablePath, key)
		case "table":
			return readRows(ctx, db, tablePath, key)
		default:
			return readQueryDo(ctx, db, tablePath, key)
		}
	}
	fmt.Printf("Прогрев: %d операций чтения через %s (не входят в измерение)...\n", warmupReads, label)
	for i := 0; i < warmupReads; i++ {
		if err := readOne(); err != nil {
			return err
		}
	}
	fmt.Printf("Начинаю чтение %d случайных записей через %s...\n", count, label)
	start := time.Now()
	for i := 0; i < count; i++ {
		if err := readOne(); err != nil {
			return err
		}
	}
	elapsed := time.Since(start).Seconds()
	ms := 0.0
	if count > 0 {
		ms = elapsed / float64(count) * 1000
	}
	fmt.Printf("Этап: Чтение %d записей завершено за %.4f сек. (%.6f мс/чтение)\n", count, elapsed, ms)
	return nil
}

func queryText(tablePath string) string {
	return fmt.Sprintf("DECLARE $key AS Utf8; SELECT `value` FROM `%s` WHERE `key` = $key", tablePath)
}

func queryParams(key string) query.ExecuteOption {
	return query.WithParameters(ydb.ParamsBuilder().Param("$key").Text(key).Build())
}

// readQueryDo повторяет ydb.QuerySessionPool.retry_operation_sync: сессия и execute внутри цикла повторов.
func readQueryDo(ctx context.Context, db *ydb.Driver, tablePath, key string) error {
	return db.Query().Do(ctx, func(ctx context.Context, s query.Session) error {
		res, err := s.Query(ctx, queryText(tablePath),
			queryParams(key),
			query.WithTxControl(query.SerializableReadWriteTxControl(query.CommitTx())),
		)
		if err != nil {
			return err
		}
		defer func() { _ = res.Close(ctx) }()
		for rs, err := range res.ResultSets(ctx) {
			if err != nil {
				return err
			}
			for row, err := range rs.Rows(ctx) {
				if err != nil {
					return err
				}
				var value string
				if err = row.ScanNamed(query.Named("value", &value)); err != nil {
					return err
				}
			}
		}
		return nil
	}, query.WithIdempotent())
}

// readQueryRow повторяет QuerySessionPool.execute_with_retries: повтор делает сам клиент.
func readQueryRow(ctx context.Context, db *ydb.Driver, tablePath, key string) error {
	row, err := db.Query().QueryRow(ctx, queryText(tablePath),
		queryParams(key),
		query.WithTxControl(query.SerializableReadWriteTxControl(query.CommitTx())),
		query.WithIdempotent(),
	)
	if err != nil {
		return err
	}
	var value string
	return row.ScanNamed(query.Named("value", &value))
}

func readRows(ctx context.Context, db *ydb.Driver, tablePath, key string) error {
	keys := types.ListValue(types.StructValue(
		types.StructFieldValue("key", types.TextValue(key)),
	))
	res, err := db.Table().ReadRows(ctx, tablePath, keys, []options.ReadRowsOption{
		options.ReadColumns("value"),
	})
	if err != nil {
		return err
	}
	defer func() { _ = res.Close() }()
	if !res.NextResultSet(ctx) {
		return res.Err()
	}
	if res.NextRow() {
		// Колонка без NOT NULL — Optional<Utf8>. Required не снимает Optional
		// и сообщает PRIMITIVE_TYPE_ID_UNSPECIFIED.
		var value string
		if err = res.ScanNamed(named.OptionalWithDefault("value", &value)); err != nil {
			return err
		}
	}
	return res.Err()
}

func randomString(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = alphabet[rand.IntN(len(alphabet))]
	}
	return string(b)
}
