# loadconf

[English](README.md) | 繁體中文

宣告一個 struct、寫一份設定檔，就能拿到驗證過的設定、logger，以及各 driver 原生的 client（`*sql.DB`、`*gorm.DB`、`redis.UniversalClient`、`*kgo.Client` 等）。

每個 connector 都是獨立的 Go module，只用 Redis 的服務不會依賴 Kafka 或 Oracle 的 driver。需要 Go 1.26 以上。

## 目錄

- [安裝](#安裝)
- [範例](#範例)
  1. [一個設定檔](#1-一個設定檔)
  2. [依環境分檔](#2-依環境分檔)
  3. [環境變數與密碼](#3-環境變數與密碼)
  4. [多個資料庫](#4-多個資料庫)
  5. [設定放在 etcd](#5-設定放在-etcd)
  6. [driver 參數](#6-driver-參數)
  7. [讀寫分離](#7-讀寫分離)
  8. [Log 輸出到多個地方](#8-log-輸出到多個地方)
  9. [熱更新與重新連線](#9-熱更新與重新連線)
  10. [把設定注入各層](#10-把設定注入各層)
  11. [自訂設定檔路徑，沿用既有的 struct tag](#11-自訂設定檔路徑沿用既有的-struct-tag)
  12. [自訂格式](#12-自訂格式)
  13. [自訂型別與檢查](#13-自訂型別與檢查)
  14. [自訂來源](#14-自訂來源)
- [參考](#參考)
  - [來源與優先順序](#來源與優先順序)
  - [哪些來源會看 ENV](#哪些來源會看-env)
  - [環境變數的名稱](#環境變數的名稱)
  - [Struct tag](#struct-tag)
  - [Open 與 New](#open-與-new)
  - [Connector 一覽](#connector-一覽)
  - [Logger](#logger)
- [版本](#版本)

## 安裝

```bash
# 所有 module 用同一個版本號一起發佈：每個 module 都指定同一個版本。
go get github.com/linzeyan/loadconf/config@v0.1.0 \
  github.com/linzeyan/loadconf/logger@v0.1.0 \
  github.com/linzeyan/loadconf/connector/conn_gorm@v0.1.0
```

import 路徑就是 module 路徑，package 名稱是路徑的最後一段。

| import 路徑 | 內容 |
|---|---|
| `github.com/linzeyan/loadconf/config` | 載入設定，以及所有連線的設定型別（`config.MySQL`、`config.Redis` 等） |
| `github.com/linzeyan/loadconf/config/etcd` | etcd 來源。獨立的 module，不用 etcd 的服務不會依賴 etcd client |
| `github.com/linzeyan/loadconf/logger` | slog logger 與各種輸出 |
| `github.com/linzeyan/loadconf/logger/logger_zap`、`…/logger_zerolog`、`…/sink_otlp` | 用同一份設定建立 zap 或 zerolog logger；OTLP 輸出 |
| `github.com/linzeyan/loadconf/connector/conn_<driver>` | 每個 driver 一個 module，見 [Connector 一覽](#connector-一覽) |

[config/example.yaml](config/example.yaml) 列出所有內建設定與預設值，附三個自訂區段，註解是中文。[config/schema.json](config/schema.json) 描述內建設定，供編輯器補全與檢查；VS Code 的 YAML 擴充套件在設定檔第一行加上 `# yaml-language-server: $schema=https://raw.githubusercontent.com/linzeyan/loadconf/main/config/schema.json` 即可。兩個檔都由 `make generate` 從 Go 型別產生。

## 範例

每個範例先列**以前**：熱門開源專案不用 loadconf 時怎麼寫同一件事，設定檔和程式碼都節錄自連結的檔案，並用表格列出差異。接著是**用 loadconf**，同樣附上設定檔和程式碼：在前面某個範例上多加一件事，並寫明加了什麼。

### 1 一個設定檔

**以前**，節錄自 [gin-vue-admin](https://github.com/flipped-aurora/gin-vue-admin)（[config.yaml](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config.yaml#L103-L116)、[config/db_list.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config/db_list.go)、[config/gorm_mysql.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config/gorm_mysql.go)、[core/viper.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/core/viper.go)、[initialize/gorm_mysql.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/initialize/gorm_mysql.go)）：

```yaml
# config.yaml
mysql:
    path: ""
    port: ""
    config: ""                # DSN 的 query string
    db-name: ""
    username: ""
    password: ""
    max-idle-conns: 10
    max-open-conns: 100
    conn-max-lifetime: 0      # 秒
    log-mode: ""
    log-zap: false
```

```go
// config/db_list.go
type GeneralDB struct {
	Path            string `mapstructure:"path" json:"path" yaml:"path"`
	Port            string `mapstructure:"port" json:"port" yaml:"port"`
	Config          string `mapstructure:"config" json:"config" yaml:"config"` // DSN 的 query string
	Dbname          string `mapstructure:"db-name" json:"db-name" yaml:"db-name"`
	Username        string `mapstructure:"username" json:"username" yaml:"username"`
	Password        string `mapstructure:"password" json:"password" yaml:"password"`
	MaxIdleConns    int    `mapstructure:"max-idle-conns" json:"max-idle-conns" yaml:"max-idle-conns"`
	MaxOpenConns    int    `mapstructure:"max-open-conns" json:"max-open-conns" yaml:"max-open-conns"`
	ConnMaxLifetime int    `mapstructure:"conn-max-lifetime" json:"conn-max-lifetime" yaml:"conn-max-lifetime"` // 秒
	// …
}

// config/gorm_mysql.go
func (m *Mysql) Dsn() string {
	return m.Username + ":" + m.Password + "@tcp(" + m.Path + ":" + m.Port + ")/" + m.Dbname + "?" + m.Config
}

// core/viper.go
v := viper.New()
v.SetConfigFile(config)
v.SetConfigType("yaml")
if err := v.ReadInConfig(); err != nil {
	panic(fmt.Errorf("fatal error config file: %w", err))
}
if err := v.Unmarshal(&global.GVA_CONFIG); err != nil {
	panic(fmt.Errorf("fatal error unmarshal config: %w", err))
}

// initialize/gorm_mysql.go
db, err := gorm.Open(mysql.New(mysql.Config{DSN: m.Dsn()}), internal.Gorm.Config(m.GeneralDB))
if err != nil {
	panic(err)
}
sqlDB, _ := db.DB()
sqlDB.SetMaxIdleConns(m.MaxIdleConns)
sqlDB.SetMaxOpenConns(m.MaxOpenConns)
sqlDB.SetConnMaxLifetime(time.Duration(m.ConnMaxLifetime) * time.Second)
```

| | gin-vue-admin | loadconf |
|---|---|---|
| 設定型別 | 每個專案自己寫，每個欄位掛三種 tag | `config.MySQL`；自己的欄位不需要 tag |
| DSN | 在 `Dsn()` 裡用字串串接；額外參數是一整串原始 query string | 由欄位組成；參數寫成 `params` 底下的 map |
| 時間長度 | 秒數的 int，在程式裡乘上去 | `5m`、`90s` |
| 連線池 | 手動設定；沒寫的 key 是 0，而 `SetMaxIdleConns(0)` 代表不保留閒置連線 | 依設定檔套用；沒寫的 key 沿用 database/sql 的預設 |
| 寫錯 | 拼錯的 key 被忽略；host 空白要到連線時才發現 | 拼錯的 key 記一筆警告；所有不合法的值一次列出，各帶 key 的完整路徑 |
| 連線 | 沒有期限，除非 query string 設了 `timeout` | 在 `ping_timeout`（3s）內 ping |

**用 loadconf**。`config.yaml`：

```yaml
# key 是欄位名稱的 snake_case，產品名稱保持完整：
# MySQL -> mysql、MaxOpenConns -> max_open_conns。比對不分大小寫。
port: 8080
mysql:
  host: 127.0.0.1         # 沒寫 port 就是 3306
  user: app
  password: dev-only
  database: shop
  max_open_conns: 20      # 沒寫或寫 0：沿用 database/sql 的預設，不限制
  conn_max_lifetime: 5m
```

`main.go`：

```go
package main

import (
	"context"
	"log"

	"github.com/linzeyan/loadconf/config"
	"github.com/linzeyan/loadconf/connector/conn_gorm"
)

// 欄位不需要 tag。
type Config struct {
	Port  int `default:"8080"` // 沒有任何來源設定 port 時使用
	MySQL config.MySQL
}

func main() {
	ctx := context.Background()
	// 副檔名決定格式：.yaml、.yml、.json 或 .toml。
	// Load 依序合併來源、套用預設值、解碼、驗證，並一次列出所有問題，
	// 每一筆都帶 key 的完整路徑：
	//   config: decode: mysql.max_open_conns: invalid integer "many"
	//   mysql.port: invalid integer "abc"
	// 對不到任何欄位的 key（通常是拼錯字）只會記一筆警告：
	//   WARN config keys match no field and are ignored source=file(config.yaml) keys=[mysql.hots]
	// 加上 config.WithStrict() 就改為錯誤。
	cfg, err := config.Load[Config](ctx, config.From(config.File("config.yaml")))
	if err != nil {
		log.Fatal(err)
	}

	// OpenMySQL 建立連線池，並在 ping_timeout（預設 3s）內 ping。
	// ping 失敗時，先關掉連線池再回傳錯誤。
	db, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn_gorm.Close(db)

	log.Printf("listening on :%d", cfg.Port)
}
```

### 2 依環境分檔

**以前**，節錄自 gin-vue-admin（[config.yaml](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config.yaml)、[config.docker.yaml](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config.docker.yaml)、[Dockerfile](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/Dockerfile#L31)、[core/viper.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/core/viper.go)、[core/internal/constant.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/core/internal/constant.go)）。repo 裡有兩份完整的設定檔；Dockerfile 執行的是 `./server -c config.docker.yaml`。

```yaml
# config.yaml：291 行
redis:
    useCluster: false
    addr: 127.0.0.1:6379
    username: ""
    password: ""
    db: 0
# …
system:
    # …
    disable-auto-migrate: false
mysql:
    # …
    conn-max-lifetime: 0
```

```yaml
# config.docker.yaml：282 行，為了改位址而複製一份 config.yaml
redis:
    useCluster: false
    addr: 177.7.0.14:6379
    # 少了 username
    password: ""
    db: 0
# … 除了位址都一樣
system:
    # …
    # 少了 disable-auto-migrate
mysql:
    # …
    # 少了 conn-max-lifetime，其他五個資料庫區段也一樣
```

```go
// getConfigPath 挑一個檔案，只讀那一個。
func getConfigPath() (config string) {
	flag.StringVar(&config, "c", "", "choose config file.")
	flag.Parse()
	if config != "" {
		return
	}
	if env := os.Getenv("GVA_CONFIG"); env != "" {
		return env
	}
	switch gin.Mode() {
	case gin.DebugMode:
		config = "config.debug.yaml"
	case gin.ReleaseMode:
		config = "config.release.yaml"
	case gin.TestMode:
		config = "config.test.yaml"
	}
	if _, err := os.Stat(config); err != nil {
		config = "config.yaml"
	}
	return
}
```

| | gin-vue-admin | loadconf |
|---|---|---|
| 讀哪些檔 | 一個；每個環境的檔案都重複一次共用的 key | `app.yaml`，再把 `app.$ENV.yaml` 逐 key 蓋上去 |
| 之後新增的 key | 每份複本都要手動補；`config.docker.yaml` 已經少了三個 | 在 `app.yaml` 加一次 |
| 環境沒有自己的檔案 | 改用 `config.yaml` 執行 | `Load` 失敗，並寫出找的是哪個檔 |
| 由什麼決定 | `-c`，其次 `$GVA_CONFIG`，再其次 gin 的模式 | `$ENV`；`$CONFIG_PATH` 指定單一檔案 |

**用 loadconf**，和範例 1 的差別：`config.File("config.yaml")` 換成 `config.Profile("app")`。

```
configs/
├── app.yaml        # 所有環境共用；可以沒有
├── app.dev.yaml    # ENV=dev，以及沒設 ENV 時
└── app.prod.yaml   # ENV=prod
```

```yaml
# configs/app.yaml
port: 8080
mysql:
  user: app
  database: shop
  max_open_conns: 20
```

```yaml
# configs/app.dev.yaml：逐個 key 合併進 app.yaml
mysql:
  host: 127.0.0.1
  password: dev-only
```

```yaml
# configs/app.prod.yaml：密碼改由環境變數提供（範例 3）
mysql:
  host: db.prod.internal
  max_open_conns: 100     # 蓋掉 app.yaml 的 20；user、database 保留
```

```go
package main

import (
	"context"
	"log"

	"github.com/linzeyan/loadconf/config"
	"github.com/linzeyan/loadconf/connector/conn_gorm"
)

type Config struct {
	Port  int `default:"8080"`
	MySQL config.MySQL
}

func main() {
	ctx := context.Background()
	// 先讀 configs/app.yaml，再用 configs/app.$ENV.yaml 蓋上去。
	// 每次載入都會記下實際讀了哪些檔案：
	//   INFO config loaded sources="[file(configs/app.yaml) file(configs/app.dev.yaml)]"
	cfg, err := config.Load[Config](ctx, config.From(config.Profile("app")))
	if err != nil {
		log.Fatal(err)
	}

	db, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn_gorm.Close(db)

	log.Printf("listening on :%d", cfg.Port)
}
```

| 執行時 | 讀的檔案 | `mysql.host` | `mysql.max_open_conns` |
|---|---|---|---|
| 沒設 `ENV`，或 `ENV=dev` | `app.yaml`，再讀 `app.dev.yaml` | `127.0.0.1` | 20 |
| `ENV=prod` | `app.yaml`，再讀 `app.prod.yaml` | `db.prod.internal` | 100 |
| `ENV=stage` | 不讀任何檔案，`Load` 失敗：`no config file app.stage{.yaml,.yml,.json,.toml} in ./configs` | | |
| `CONFIG_PATH=/etc/app/app.yaml` | 只讀這個檔，不看 `ENV` | 取自該檔 | 取自該檔 |

`Profile` 的選項：

```go
config.Profile("app", config.ProfileDir("/etc/app"))              // 檔案所在目錄，預設 ./configs
config.Profile("app", config.ProfileEnvs("dev", "stage", "prod")) // 其他 ENV 一律失敗：unsupported ENV="prdo" (want one of dev, stage, prod)
config.Profile("app", config.ProfileEnvVar("APP_ENV"))            // 改讀 APP_ENV，不讀 ENV
config.Profile("app", config.ProfileDefaultEnv("local"))          // 變數沒設時的環境，預設 dev
config.Profile("app", config.ProfilePathEnvVar("APP_CONFIG"))     // 指定單一檔案的變數，預設 CONFIG_PATH
```

### 3 環境變數與密碼

**以前**，節錄自 [go-clean-arch](https://github.com/bxcodec/go-clean-arch)（[example.env](https://github.com/bxcodec/go-clean-arch/blob/e06c6d0cb37069b0ef56e3df67f80ca130a1ab82/example.env)、[app/main.go](https://github.com/bxcodec/go-clean-arch/blob/e06c6d0cb37069b0ef56e3df67f80ca130a1ab82/app/main.go)）。沒有設定檔，每個設定都是環境變數；`example.env` 複製成 `.env` 使用：

```bash
# example.env
DEBUG = True
SERVER_ADDRESS = ":9090"
CONTEXT_TIMEOUT = 2
DATABASE_HOST = "localhost"
DATABASE_PORT = "3306"
DATABASE_USER = "user"
DATABASE_PASS = "password"
DATABASE_NAME = "article"
```

```go
func init() {
	err := godotenv.Load()
	if err != nil {
		log.Fatal("Error loading .env file")
	}
}

func main() {
	dbHost := os.Getenv("DATABASE_HOST")
	dbPort := os.Getenv("DATABASE_PORT")
	dbUser := os.Getenv("DATABASE_USER")
	dbPass := os.Getenv("DATABASE_PASS")
	dbName := os.Getenv("DATABASE_NAME")
	connection := fmt.Sprintf("%s:%s@tcp(%s:%s)/%s", dbUser, dbPass, dbHost, dbPort, dbName)
	// …
	timeoutStr := os.Getenv("CONTEXT_TIMEOUT")
	timeout, err := strconv.Atoi(timeoutStr)
	if err != nil {
		log.Println("failed to parse timeout, using default timeout")
		timeout = defaultTimeout
	}
	timeoutContext := time.Duration(timeout) * time.Second
	// …
}
```

| | go-clean-arch | loadconf |
|---|---|---|
| `.env` | 必須存在：沒有檔案就結束程序，正式環境也一樣 | `DotEnvOptional()`：有才讀 |
| 讀取 | 每個設定一次 `os.Getenv` | `config.Env("APP")` 把每個 `APP_` 開頭的變數對到它的 key |
| 設定檔 | 沒有：每個設定都是環境變數 | 設定檔和環境變數並用；一個變數覆寫一個 key |
| 型別 | 手動轉換；`CONTEXT_TIMEOUT=2s` 只記一行 log，然後用預設值執行 | 依欄位型別解碼；值不合法時 `Load` 失敗，並寫出 key |
| 變數沒設 | 空字串，直接組進 DSN | 必填欄位讓 `Load` 失敗 |
| 密碼 | 一般字串 | `config.Secret`：任何 fmt verb 都印成 `******` |

**用 loadconf**，和範例 2 的差別：來源多了 `config.DotEnv` 和 `config.Env`；`PaymentKey` 的型別是 `config.Secret`。範例 2 的設定檔放所有部署共用的設定；環境變數只帶各部署不同的部分，例如密碼。

```yaml
# configs/app.yaml：和範例 2 相同，裡面沒有密碼
port: 8080
mysql:
  user: app
  database: shop
  max_open_conns: 20
```

```go
package main

import (
	"context"
	"log"

	"github.com/linzeyan/loadconf/config"
	"github.com/linzeyan/loadconf/connector/conn_gorm"
)

type Config struct {
	// env:"PORT" 在所有來源之後讀取 $PORT，
	// 所以平台指定的 port 會蓋過設定檔，也蓋過 APP_PORT。
	Port int `default:"8080" env:"PORT"`
	// config.MySQL 的密碼欄位本來就是 config.Secret。
	MySQL config.MySQL
	// 非空的 Secret 用任何 fmt 格式印出都是 ******；Value() 才會回傳原文。
	PaymentKey  config.Secret
	PaymentHost string `default:"https://pay.example.com"`
}

func main() {
	ctx := context.Background()
	// 後面的來源逐個 key 蓋過前面的。
	cfg, err := config.Load[Config](ctx, config.From(
		config.Profile("app"),
		// 工作目錄下的 .env，給本機開發用。沒加 DotEnvOptional 時，
		// 檔案不存在就是錯誤。名稱對應 key 的規則和下面的 Env 相同。
		config.DotEnv(".env", "APP", config.DotEnvOptional()),
		// APP_MYSQL__PASSWORD 設定 mysql.password：「__」分隔層級，
		// 單一個「_」留在 key 裡。空值視為沒設定。
		config.Env("APP"),
	))
	if err != nil {
		log.Fatal(err)
	}
	// 印出 ... Password:****** ... PaymentKey:******
	log.Printf("config: %+v", *cfg)

	db, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn_gorm.Close(db)

	pay(cfg.PaymentHost, cfg.PaymentKey.Value())
}

func pay(host, key string) {}
```

```bash
# .env：只給本機開發用，不要進版控
APP_MYSQL__PASSWORD=dev-only
APP_PAYMENT_KEY=test-key
```

```bash
# 正式環境
ENV=prod                      # 選用 configs/app.prod.yaml
APP_MYSQL__PASSWORD=s3cret    # mysql.password
APP_PAYMENT_KEY=live-key      # payment_key
PORT=9090                     # Port 的 env tag；APP_PORT=9090 也可以，但兩個都設時 PORT 優先
```

### 4 多個資料庫

**以前**，節錄自 gin-vue-admin（[config.yaml](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config.yaml)、[initialize/db_list.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/initialize/db_list.go)、[global/global.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/global/global.go)）：

```yaml
# 主資料庫在 mysql 底下；其他的放在旁邊的清單。
db-list:
  - disable: true
    type: ""            # mysql、pgsql、mssql 或 oracle
    alias-name: ""      # 在 db-list 裡不可重複
    path: ""
    port: ""
    db-name: ""
    username: ""
    password: ""
    max-idle-conns: 10
    max-open-conns: 100
```

```go
// initialize/db_list.go
func DBList() {
	dbMap := make(map[string]*gorm.DB)
	for _, info := range global.GVA_CONFIG.DBList {
		if info.Disable {
			continue
		}
		switch info.Type {
		case "mysql":
			dbMap[info.AliasName] = GormMysqlByConfig(config.Mysql{GeneralDB: info.GeneralDB})
		case "pgsql":
			dbMap[info.AliasName] = GormPgSqlByConfig(config.Pgsql{GeneralDB: info.GeneralDB})
		// mssql、oracle …
		default:
			continue
		}
	}
	global.GVA_DBList = dbMap
}

// global/global.go
func MustGetGlobalDBByDBName(dbname string) *gorm.DB {
	lock.RLock()
	defer lock.RUnlock()
	db, ok := GVA_DBList[dbname]
	if !ok || db == nil {
		panic("db no init")
	}
	return db
}
```

| | gin-vue-admin | loadconf |
|---|---|---|
| 宣告 | 主資料庫用 `mysql`，其他的用 `db-list`；Redis 同樣分成 `redis` 和 `redis-list` | `config.Named[config.MySQL]`：`mysql` 以名稱存放所有實例 |
| 種類 | 所有種類共用一個清單；由 `type` 挑建構函式，不認得的 type 直接略過，不留任何訊息 | 每種資料庫一個有型別的欄位 |
| 名稱 | 靠註解要求不重複；`alias-name` 重複時，後面的資料庫取代前面的 | 名稱重複時 `Load` 失敗 |
| 部署時改一個實例 | 改檔案 | `APP_MYSQL__REPORT__PASSWORD=…` |
| 取用 | 全域 map | 載入後的設定上的 `MustGet`、`Get`、`All` |

**用 loadconf**，和範例 3 的差別：`config.MySQL` 換成 `config.Named[config.MySQL]`，程式用名稱挑實例。

```yaml
# configs/app.yaml
mysql:                   # map：每個 key 是實例名稱
  orders:
    host: db1
    user: app
    database: orders
  report:
    host: db2
    user: report
    database: report
redis:                   # 也可以寫成清單，每一項帶 name
  - name: cache
    addrs: ["r1:6379"]
  - name: session
    addrs: ["r2:6379", "r3:6379"]   # 超過一個位址：cluster client
# 在 flow mapping {...} 裡，host:port 要加引號：{addrs: [r1:6379]} 會把
# r1:6379 解析成 map。上面這種 block 寫法不需要引號。
```

```go
package main

import (
	"context"
	"log"

	"github.com/redis/go-redis/v9"

	"github.com/linzeyan/loadconf/config"
	"github.com/linzeyan/loadconf/connector/conn_gorm"
	"github.com/linzeyan/loadconf/connector/conn_redis"
)

type Config struct {
	// Named 依名稱存放多個實例。只有一個資料庫時，
	// 用 config.MySQL 就夠了（範例 1～3）。
	MySQL config.Named[config.MySQL]
	Redis config.Named[config.Redis]
}

func main() {
	ctx := context.Background()
	cfg, err := config.Load[Config](ctx, config.From(config.Profile("app"), config.Env("APP")))
	if err != nil {
		log.Fatal(err)
	}

	// 名稱不存在時 MustGet 會 panic，適合在啟動階段使用。
	// 名稱比對不分大小寫。
	orders, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL.MustGet("orders"))
	if err != nil {
		log.Fatal(err)
	}
	defer conn_gorm.Close(orders)

	// Get 會回報實例是否存在，用在可有可無的實例。
	if reportCfg, ok := cfg.MySQL.Get("report"); ok {
		report, err := conn_gorm.OpenMySQL(ctx, reportCfg)
		if err != nil {
			log.Fatal(err)
		}
		defer conn_gorm.Close(report)
	}

	// All 依名稱排序，逐一列出所有實例。
	caches := map[string]redis.UniversalClient{}
	for name, rc := range cfg.Redis.All() {
		c, err := conn_redis.Open(ctx, rc)
		if err != nil {
			log.Fatalf("redis %s: %v", name, err)
		}
		defer c.Close()
		caches[name] = c
	}
}
```

多個來源依實例名稱逐一合併，所以環境變數可以只改某個實例的某個欄位，也可以新增實例：

```bash
APP_MYSQL__REPORT__PASSWORD=s3cret   # report 的其他欄位不變
APP_MYSQL__ARCHIVE__HOST=10.0.0.3    # 新增實例 archive，完全由環境變數定義
```

### 5 設定放在 etcd

**以前**，節錄自 [viper](https://github.com/spf13/viper) 的 [README](https://github.com/spf13/viper/blob/528f7416c4b56a4948673984b190bf8713f0c3c4/README.md#remote-keyvalue-store-support)。整份設定是一個 YAML 文件，存成 etcd key `/config/hugo.yml` 的值；README 沒有列出文件內容。

```go
import _ "github.com/spf13/viper/remote"

var runtime_viper = viper.New()

runtime_viper.AddRemoteProvider("etcd", "http://127.0.0.1:4001", "/config/hugo.yml")
runtime_viper.SetConfigType("yaml") // 從 byte stream 看不出副檔名

err := runtime_viper.ReadRemoteConfig()
runtime_viper.Unmarshal(&runtime_conf)

go func() {
	for {
		time.Sleep(time.Second * 5) // 每次請求後等待

		err := runtime_viper.WatchRemoteConfig()
		if err != nil {
			log.Errorf("unable to read remote config: %v", err)
			continue
		}

		runtime_viper.Unmarshal(&runtime_conf)
	}
}()
```

| | viper | loadconf |
|---|---|---|
| etcd client | viper 用一個 endpoint 字串建立，沒有帳號密碼的參數 | 你自己設定的 `clientv3.Client` |
| 存放方式 | 一個 key 存整份文件 | 一整份文件（`etcd.Key`）或每個欄位一個 key（`etcd.Prefix`） |
| 分層 | 一份遠端文件 | 多個 key 與 prefix 依序合併，最後是 `config.Env` |
| 變更 | 自己寫迴圈：sleep、讀取、`Unmarshal` 進正在使用的 struct | 和檔案一樣用 `Watch`；從上次讀取的 revision 接續 |

**用 loadconf**，和範例 4 的差別：設定改從 etcd 讀。程式得先知道 etcd 在哪裡才讀得到，所以分兩段載入。

```bash
# 環境變數只說明 etcd 在哪裡，其他什麼都不放。
APP_ETCD__ENDPOINTS=etcd1:2379,etcd2:2379
APP_ETCD__USERNAME=order-service
APP_ETCD__PASSWORD=s3cret
```

```yaml
# etcd key /order-service/prod/config.yaml 的值：內容和範例 4 的
# configs/app.yaml 是同一種文件
port: 9090
mysql:
  orders:
    host: db1
    user: app
    database: orders
```

```go
package main

import (
	"cmp"
	"context"
	"log"
	"os"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/linzeyan/loadconf/config"
	"github.com/linzeyan/loadconf/config/etcd"
	"github.com/linzeyan/loadconf/connector/conn_gorm"
)

// Bootstrap 是連上 etcd 之前需要的設定。
type Bootstrap struct {
	Etcd EtcdClient
}

type EtcdClient struct {
	Endpoints []string `validate:"min=1"`
	Username  string
	Password  config.Secret
}

type Config struct {
	Port  int `default:"8080"`
	MySQL config.Named[config.MySQL]
}

func main() {
	ctx := context.Background()
	// ENV 只決定 Profile 讀哪個檔名。etcd 的 key 寫什麼就讀什麼，
	// 所以環境必須放進 key 裡。cmp.Or 套用和 Profile 相同的規則
	// （沒設就是 dev），讓檔案和 etcd 的環境一致。
	env := cmp.Or(os.Getenv("ENV"), "dev")

	// 第一段，從環境變數讀：APP_ETCD__ENDPOINTS=etcd1:2379,etcd2:2379
	boot, err := config.Load[Bootstrap](ctx, config.From(config.Env("APP")))
	if err != nil {
		log.Fatal(err)
	}
	// 有 Username 時，clientv3.New 會立刻認證，etcd 連不上就失敗；
	// 沒有時，New 不做任何 I/O，要到第一次讀取才會失敗。
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   boot.Etcd.Endpoints,
		Username:    boot.Etcd.Username,
		Password:    boot.Etcd.Password.Value(),
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer cli.Close()

	// 第二段。每次讀 etcd 最多等 5s（用 etcd.Timeout 調整）：
	//   config: load etcd-key(/order-service/prod/config.yaml): context deadline exceeded
	// key 不存在也會失敗，除非來源加上 etcd.Optional()：
	//   config: load etcd-key(/order-service/prod/config.yaml): key /order-service/prod/config.yaml not found
	cfg, err := config.Load[Config](ctx, config.From(
		// 一個 key 存整份文件，副檔名 .yaml 決定格式。
		etcd.Key(cli, "/order-service/"+env+"/config.yaml"),
		config.Env("APP"), // 仍然可以覆寫單一欄位
	))
	if err != nil {
		log.Fatal(err)
	}

	db, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL.MustGet("orders"))
	if err != nil {
		log.Fatal(err)
	}
	defer conn_gorm.Close(db)
}
```

key 有三種排法：

| 來源 | etcd 裡存的內容 | 適合 |
|---|---|---|
| `etcd.Key(cli, "/order-service/prod/config.yaml")` | 一個 key 存整份 YAML | 整份設定一起審、一起改 |
| `etcd.Key(cli, "/sport/prod", etcd.Format("json"))` | 一個沒有副檔名的 key 存整份 JSON | 沿用既有的 `/{app}/{env}` JSON；`"MySQL"` 這類大寫 key 也對得上 |
| `etcd.Prefix(cli, "/order-service/prod/")` | 一個欄位一個 key，如下 | 不同欄位由不同的人或工具維護 |

```
# etcd.Prefix：前綴之後的部分以「/」分層，就是 key 的路徑。
# 值一律是字串，轉型規則和環境變數相同。
/order-service/prod/port                    9090
/order-service/prod/mysql/orders/host       db1
/order-service/prod/mysql/orders/password   s3cret
/order-service/prod/redis/cache/addrs       r1:6379,r2:6379
```

```go
// 像 app.yaml 和 app.$ENV.yaml 一樣分成共用層與環境層：
cfg, err := config.Load[Config](ctx, config.From(
	etcd.Prefix(cli, "/order-service/common/"),  // 所有環境共用
	etcd.Prefix(cli, "/order-service/"+env+"/"), // 這個環境，蓋過共用層
	config.Env("APP"),
))
```

兩種來源都能監看：在 `Loader.Watch`（範例 9）底下，key 或前綴底下有變動就會重新載入。監看從上次讀取的 revision 接著開始，中間的變動不會漏掉。

### 6 driver 參數

**以前**，節錄自 gin-vue-admin（[config.yaml](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config.yaml#L21-L34)、[config/redis.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config/redis.go)、[initialize/redis.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/initialize/redis.go)）：

```yaml
# config.yaml：程式讀的 key 全在這裡，沒有別的
redis:
    useCluster: false
    addr: 127.0.0.1:6379      # useCluster 為 true 時不使用
    username: ""
    password: ""
    db: 0
    clusterAddrs:
        - "172.21.0.3:7000"
        - "172.21.0.4:7001"
        - "172.21.0.2:7002"
```

```go
// config/redis.go
type Redis struct {
	Name         string   `mapstructure:"name" json:"name" yaml:"name"`
	Addr         string   `mapstructure:"addr" json:"addr" yaml:"addr"`
	Username     string   `mapstructure:"username" json:"username" yaml:"username"`
	Password     string   `mapstructure:"password" json:"password" yaml:"password"`
	DB           int      `mapstructure:"db" json:"db" yaml:"db"`
	UseCluster   bool     `mapstructure:"useCluster" json:"useCluster" yaml:"useCluster"`
	ClusterAddrs []string `mapstructure:"clusterAddrs" json:"clusterAddrs" yaml:"clusterAddrs"`
}

// initialize/redis.go
if redisCfg.UseCluster {
	client = redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    redisCfg.ClusterAddrs,
		Username: redisCfg.Username,
		Password: redisCfg.Password,
	})
} else {
	client = redis.NewClient(&redis.Options{
		Addr:     redisCfg.Addr,
		Username: redisCfg.Username,
		Password: redisCfg.Password,
		DB:       redisCfg.DB,
	})
}
```

| | gin-vue-admin | loadconf |
|---|---|---|
| driver 參數 | 只有上面這些欄位；要設 pool size 或 timeout，就得加欄位、加一行程式 | `redis.UniversalOptions` 的任何欄位，寫在 `options` 底下 |
| 拼錯的 key | 被忽略 | `Open` 失敗：`unknown options: pool_sise` |
| Cluster | `useCluster` 加上另一份位址清單 | `addrs` 超過一個位址 |

**用 loadconf**，和範例 4 的差別：設定型別以外的 driver 參數寫在設定檔的 `options` 或 `params`；只有函式和 hook 寫在程式裡。

```yaml
# configs/app.yaml
redis:
  addrs: ["r1:6379"]
  # options 解碼到 driver 原生的 struct（這裡是 redis.UniversalOptions），
  # 欄位名稱用 snake_case。key 拼錯、型別不對，或這個 key 已有專屬欄位，
  # Open 都會失敗：
  #   unknown options: pool_sise
  #   options.password: set by its own config key, not in options
  # key 跟著 driver 版本走：升級後若欄位改名，Open 會用同樣的錯誤失敗，
  # 而不是默默忽略這個設定。
  options: {pool_size: 50, read_timeout: 2s}

kafka:
  brokers: ["k1:9092"]
  # 只有 conn_kafka_sarama 會讀：對應 sarama.Config，巢狀 struct 寫成巢狀 map。
  # conn_kafka_franz 遇到 options 會直接失敗；它的設定要在程式裡傳 kgo option。
  options:
    producer: {compression: zstd, retry: {max: 5}}

postgres:
  main:
    host: pg
    # params 原樣附加到 DSN（MySQL、PostgreSQL、SQL Server、Oracle、Trino、
    # MongoDB）。從環境變數進來的 key 會變成小寫，所以大小寫有意義的參數
    # （例如 MySQL 的 parseTime）請寫在檔案裡。
    params: {sslmode: require, application_name: order-service}
```

```go
package main

import (
	"context"
	"log"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/linzeyan/loadconf/config"
	"github.com/linzeyan/loadconf/connector/conn_kafka_franz"
	"github.com/linzeyan/loadconf/connector/conn_redis"
)

type Config struct {
	Redis    config.Redis
	Kafka    config.Kafka
	Postgres config.Named[config.Postgres] // 開法同範例 4
}

func main() {
	ctx := context.Background()
	cfg, err := config.Load[Config](ctx, config.From(config.Profile("app"), config.Env("APP")))
	if err != nil {
		log.Fatal(err)
	}

	// 函式寫不進設定檔，所以在程式裡傳。程式傳入的 option
	// 在設定檔之後套用，會蓋過設定檔的值。
	rdb, err := conn_redis.Open(ctx, cfg.Redis, func(o *redis.UniversalOptions) {
		o.OnConnect = func(ctx context.Context, cn *redis.Conn) error { return nil }
	})
	if err != nil {
		log.Fatal(err)
	}
	defer rdb.Close()

	// franz-go 以函式設定，所以它的設定都是 kgo option。
	kc, err := conn_kafka_franz.Open(ctx, cfg.Kafka, kgo.DefaultProduceTopic("events"))
	if err != nil {
		log.Fatal(err)
	}
	defer kc.Close()
}
```

```bash
go doc github.com/linzeyan/loadconf/config.Redis   # 列出設定型別的所有欄位
```

### 7 讀寫分離

**以前**，節錄自 [gorm](https://github.com/go-gorm/gorm) 的文件（[DBResolver](https://gorm.io/docs/dbresolver.html)）。沒有設定檔：DSN 和連線池都寫在程式裡，要搬進設定檔得由各專案自己處理。

```go
db, err := gorm.Open(mysql.Open("db1_dsn"), &gorm.Config{})

db.Use(
	dbresolver.Register(dbresolver.Config{
		Replicas: []gorm.Dialector{mysql.Open("db3_dsn"), mysql.Open("db4_dsn")},
		Policy:   dbresolver.RandomPolicy{},
	}).
		SetConnMaxIdleTime(time.Hour).
		SetConnMaxLifetime(24 * time.Hour).
		SetMaxIdleConns(100).
		SetMaxOpenConns(200),
)
```

| | gorm 文件 | loadconf |
|---|---|---|
| DSN | 每個資料庫一個字串，像範例 1 那樣手組 | 每個實例一份設定；`<<: *orders` 複製 primary 的設定 |
| 連線池 | 整個 resolver 共用一組設定 | 每個實例有自己的 `max_open_conns` 等設定 |
| 關閉 | 關 `db.DB()` 只關到 primary 的連線池 | `conn_gorm.Close` 關掉所有連線池 |

**用 loadconf**，和範例 4 的差別：多一個實例當讀取用的 replica，用 `conn_gorm.WithMySQLReplicas` 掛上（PostgreSQL 用 `WithPostgresReplicas`）。

```yaml
mysql:
  orders: &orders           # &orders 替這個 mapping 命名
    host: db-primary
    user: app
    database: shop
    max_open_conns: 50
  orders_replica:
    <<: *orders             # 複製 orders 的所有 key，
    host: db-replica        # 再蓋掉這兩個
    max_open_conns: 100
```

```bash
# 上面的合併只發生在檔案裡。環境變數依實例名稱覆寫，
# 所以每個實例都要各自給密碼。
APP_MYSQL__ORDERS__PASSWORD=s3cret
APP_MYSQL__ORDERS_REPLICA__PASSWORD=s3cret
```

```go
package main

import (
	"context"
	"log"

	"gorm.io/gorm"
	"gorm.io/plugin/dbresolver"

	"github.com/linzeyan/loadconf/config"
	"github.com/linzeyan/loadconf/connector/conn_gorm"
)

type Config struct {
	MySQL config.Named[config.MySQL]
}

type Order struct {
	ID     uint
	Status string
}

func main() {
	ctx := context.Background()
	cfg, err := config.Load[Config](ctx, config.From(config.Profile("app"), config.Env("APP")))
	if err != nil {
		log.Fatal(err)
	}

	// 每台 replica 的開法都和主庫相同：各自的連線池設定、開啟 parseTime，
	// 也套用 WithSQLOptions 和 WithMySQLDialector。任何一台開不起來，
	// OpenMySQL 就關掉已經開好的連線，並回傳錯誤。
	db, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL.MustGet("orders"),
		conn_gorm.WithMySQLReplicas(cfg.MySQL.MustGet("orders_replica")))
	if err != nil {
		log.Fatal(err)
	}
	// Close 也會關掉 replica 的連線池；db.DB() 只拿得到主庫的。
	defer conn_gorm.Close(db)

	order := Order{Status: "new"}
	db.Create(&order)
	db.Find(&[]Order{})
	// replica 可能還沒有這筆資料：必須讀到剛寫入內容的查詢，要指定主庫。
	db.Clauses(dbresolver.Write).First(&order, order.ID)
	db.Transaction(func(tx *gorm.DB) error {
		return tx.Model(&order).Update("status", "paid").Error
	})
}
```

| 操作 | 在哪裡執行 |
|---|---|
| `Create`、`Save`、`Update`、`Delete`、`Exec` | 主庫 |
| `Find`、`First`、`Count`、`Scan` | 隨機一台 replica |
| `Raw("SELECT …")` | replica；語句以 `FOR UPDATE` 結尾時改走主庫 |
| `Transaction` 裡的所有查詢，包含讀取 | 主庫 |
| 加了 `Clauses(dbresolver.Write)` 的讀取 | 主庫 |

### 8 Log 輸出到多個地方

**以前**，節錄自 gin-vue-admin（[config.yaml](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config.yaml)、[config/zap.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config/zap.go)、[core/zap.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/core/zap.go)、[core/internal/zap_core.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/core/internal/zap_core.go)）：

```yaml
zap:
  level: info
  format: console
  director: log
  encode-level: LowercaseColorLevelEncoder
  log-in-console: true
  retention-day: -1
```

```go
// config/zap.go
func (c *Zap) Levels() []zapcore.Level {
	levels := make([]zapcore.Level, 0, 7)
	level, err := zapcore.ParseLevel(c.Level)
	if err != nil {
		level = zapcore.DebugLevel
	}
	for ; level <= zapcore.FatalLevel; level++ {
		levels = append(levels, level)
	}
	return levels
}

// core/zap.go：每個等級一個 core，各自寫入 log/<日期>/<等級>.log；
// 設了 log-in-console 時也寫到 stdout。
levels := global.GVA_CONFIG.Zap.Levels()
cores := make([]zapcore.Core, 0, len(levels))
for i := 0; i < len(levels); i++ {
	cores = append(cores, internal.NewZapCore(levels[i]))
}
logger = zap.New(zapcore.NewTee(cores...))
```

| | gin-vue-admin | loadconf |
|---|---|---|
| 輸出 | stdout，以及每個等級每天一個檔案，寫死在程式裡 | 具名的輸出：stdout、stderr、file、syslog、gelf、elasticsearch、otlp |
| 等級 | 一個全域等級；拼錯就當成 debug | 一個全域等級，每個輸出再各有一個；拼錯時 `Load` 失敗 |
| 舊檔 | 每天一個目錄；`retention-day` 刪掉舊的 | 依大小輪替，搭配 `max_backups`、`max_age`、`compress` |
| 執行中 | 啟動時建立一次 | `log.Update` 改等級 |

**用 loadconf**，和範例 3 的差別：多了 `config.Log` 和 `logger.New`。每呼叫一次 log，紀錄就會寫到所有等級符合的輸出。

```yaml
# configs/app.yaml（mysql 同範例 2）
log:
  level: info               # 所有輸出的最低等級
  service: order-service    # 每筆紀錄都加上 service=order-service
  # stack_level: error      # 預設值：error 以上的紀錄附帶 stack 欄位
  outputs:
    stdout:                 # 沒寫 type 時，輸出的名稱就是它的型別
      format: text          # stdout、stderr、file 可以用 text，其他輸出一律 JSON
    file:
      path: /var/log/order-service/app.log
      max_size: 100MiB      # 超過就輪替（預設 100MiB）
      max_backups: 7
      compress: true
    errors:                 # 第二個檔案輸出，所以要明確寫 type
      type: file
      path: /var/log/order-service/error.log
      level: error          # 這個輸出的最低等級；實際取它和 log.level 中較高的
    elasticsearch:
      addresses: ["https://es:9200"]
      index: "logs-{service}-{date:2006.01.02}"
      level: warn
```

```yaml
# configs/app.dev.yaml：輸出依名稱合併，只寫不同的部分
log:
  level: debug
  outputs:
    file: {path: logs/app.log}         # 開檔時自動建立目錄
    errors: {path: logs/error.log}
    elasticsearch: {disabled: true}
```

```go
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/linzeyan/loadconf/config"
	"github.com/linzeyan/loadconf/connector/conn_gorm"
	"github.com/linzeyan/loadconf/logger"
)

type Config struct {
	Log   config.Log
	MySQL config.MySQL
}

func main() {
	ctx := context.Background()
	cfg, err := config.Load[Config](ctx, config.From(config.Profile("app"), config.Env("APP")))
	if err != nil {
		slog.Error("load config", "error", err) // 還沒有 logger：slog 預設寫到 stderr
		os.Exit(1)
	}
	// New 會開啟所有輸出，路徑有錯就在這裡失敗，不會等到第一筆紀錄。
	// 執行中某個輸出失敗（磁碟滿、Elasticsearch 掛了）不影響其他輸出，
	// 也不會讓 log 呼叫出錯；錯誤交給 logger.WithErrorHandler
	// （預設寫到 stderr，每個輸出每 10 秒最多一次）。
	// stdout、stderr、file、syslog、gelf 在呼叫端的 goroutine 裡寫入，
	// 其中一個變慢，每次 log 呼叫都跟著變慢。syslog、gelf 的主機連不上時，
	// log 呼叫只會等一次逾時；下次重連要等十倍的時間（最多一分鐘），
	// 這段期間的紀錄會遺失，並回報給 error handler。elasticsearch、otlp 先放進
	// 佇列再批次送出；佇列滿了就丟棄紀錄，並回報丟了幾筆。
	log, err := logger.New(ctx, cfg.Log)
	if err != nil {
		slog.Error("open logger", "error", err)
		os.Exit(1)
	}
	defer log.Close() // 送出 Elasticsearch 佇列裡剩下的紀錄
	// slog、log package，以及之後開的連線，都會寫到 log。
	log.SetDefault()

	db, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL)
	if err != nil {
		log.Error("open mysql", "error", err)
		return
	}
	defer conn_gorm.Close(db)

	log.Debug("cache warmed", "keys", 1200)
	log.Info("started")
	log.Warn("upstream slow", "ms", 900)
	log.Error("payment failed", "order", 42)
}
```

每筆紀錄會寫到哪裡（已用這份設定實際執行驗證）：

| 呼叫 | stdout | `app.log` | `error.log` | Elasticsearch |
|---|---|---|---|---|
| `log.Debug` | 只有 dev | 只有 dev | | |
| `log.Info` | ✓ | ✓ | | |
| `log.Warn` | ✓ | ✓ | | dev 以外 |
| `log.Error` | ✓ | ✓ | ✓ | dev 以外 |

```bash
APP_LOG__OUTPUTS__ELASTICSEARCH__DISABLED=true   # 部署時關掉單一輸出
```

執行中可以用 `log.Update` 立即改變等級，包括全域等級和單一輸出的等級（範例 9）。新增或移除輸出、改 `format`，則要重建 logger。syslog、gelf、otlp 的欄位見[參考：Logger](#logger)。

### 9 熱更新與重新連線

**以前**，節錄自 gin-vue-admin（[config.yaml](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config.yaml)、[core/viper.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/core/viper.go)、[initialize/reload.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/initialize/reload.go)）。服務執行中修改 `config.yaml`，以及下面的程式碼怎麼處理這次修改：

```yaml
# config.yaml
zap:
    level: debug              # 原本是 info：GVA_CONFIG 改了；啟動時建好的 logger 仍是 info
mysql:
    path: 10.0.0.2            # GVA_CONFIG 改了；GVA_DB 沿用舊連線，直到呼叫 Reload
    max-open-conns: abc       # Unmarshal 失敗，但它前面的 key 已經寫進去了
```

```go
// core/viper.go
v.WatchConfig()
v.OnConfigChange(func(e fsnotify.Event) {
	fmt.Println("config file changed:", e.Name)
	if err = v.Unmarshal(&global.GVA_CONFIG); err != nil {
		fmt.Println(err)
	}
})

// initialize/reload.go：只有呼叫 Reload 時才重建連線。
if global.GVA_DB != nil {
	db, _ := global.GVA_DB.DB()
	if err := db.Close(); err != nil {
		return err
	}
}
global.GVA_DB = Gorm()
```

| | gin-vue-admin | loadconf |
|---|---|---|
| 套用變更 | `Unmarshal` 直接寫進 `global.GVA_CONFIG`，同時 request 正在讀它：data race | 產生新的 `*Config`，以原子操作換上；`Current()` 拿到的不是舊版就是新版 |
| 不合法的變更 | 印出錯誤；解碼成功的欄位已經改掉了 | 什麼都不套用；維持目前的設定，並執行 `OnError` |
| 重建連線 | 先關掉舊的；新的開不起來時 `Gorm()` panic | 先開新的；失敗就保留舊的 |
| 編輯器分幾次寫入存檔 | 每次寫入都重新載入 | 最後一次變更後 500ms 載入一次 |

**用 loadconf**，和範例 8 的差別：`config.Load` 換成 `config.New`，由 loader 監看來源。log 等級改了立即生效；連線要在 `OnChange` 裡自己重建。同樣的修改：

```yaml
# configs/app.yaml
log:
  level: debug              # 原本是 info：OnChange 呼叫 log.Update，debug 紀錄開始出現
mysql:
  host: 10.0.0.2            # OnChange 對 10.0.0.2 開好連線池，再換上去
  max_open_conns: abc       # 整次重新載入被拒絕：上面的修改都不套用，執行 OnError
max_items: 50               # 從下一個 request 起，loader.Current().MaxItems 回傳 50
```

```go
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"reflect"
	"sync/atomic"
	"time"

	"gorm.io/gorm"

	"github.com/linzeyan/loadconf/config"
	"github.com/linzeyan/loadconf/connector/conn_gorm"
	"github.com/linzeyan/loadconf/logger"
)

type Config struct {
	Log      config.Log
	MySQL    config.MySQL
	MaxItems int `default:"100"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	loader := config.New[Config](config.From(config.Profile("app"), config.Env("APP")))
	cfg, err := loader.Load(ctx)
	if err != nil {
		slog.Error("load config", "error", err)
		os.Exit(1)
	}
	log, err := logger.New(ctx, cfg.Log)
	if err != nil {
		slog.Error("open logger", "error", err)
		os.Exit(1)
	}
	defer log.Close()
	log.SetDefault()

	first, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL)
	if err != nil {
		log.Error("open mysql", "error", err)
		return
	}
	// 程式其他地方都透過 db.Load() 取得連線，
	// 所以替換之後，接下來的每個查詢都會用到新連線。
	var db atomic.Pointer[gorm.DB]
	db.Store(first)
	defer func() { conn_gorm.Close(db.Load()) }()

	// 重新載入通過驗證、而且結果和目前的設定不同時，才會呼叫 OnChange。
	// callback 在 Watch 的 goroutine 上依序執行，下一次重新載入會等它們返回。
	loader.OnChange(func(old, next *Config) {
		if err := log.Update(next.Log); err != nil {
			log.Error("log config not applied", "error", err)
		}
		// 連線不會自動重建。Named 欄位可以用 old.MySQL.Diff(next.MySQL)
		// 取得新增、移除、變更的名稱，只重建那幾個。
		if reflect.DeepEqual(old.MySQL, next.MySQL) {
			return
		}
		// 先開新連線：新設定有錯時，舊連線繼續服務。
		fresh, err := conn_gorm.OpenMySQL(ctx, next.MySQL)
		if err != nil {
			log.Error("mysql config not applied, keeping the old connection", "error", err)
			return
		}
		stale := db.Swap(fresh)
		// 某個 request 可能在替換前一刻拿到舊連線，給它時間發出查詢。
		// database/sql 的 Close 會等執行中的查詢結束。
		time.AfterFunc(time.Minute, func() { _ = conn_gorm.Close(stale) })
		log.Info("mysql reconnected", "host", next.MySQL.Host)
	})
	// 重新載入在任何一步失敗時（讀取來源、解析、解碼、驗證）呼叫 OnError。
	// loader 已經記過這筆錯誤，並繼續使用目前的設定。
	var reloadFailures atomic.Int64 // 例如輸出成 metric 供告警使用
	loader.OnError(func(err error) { reloadFailures.Add(1) })
	// 最後一次變動後等 500ms 就重新載入（用 config.WithDebounce 調整），
	// 觸發條件：
	//   - File、Profile、DotEnv 的檔案內容改變。監看的是所在目錄，所以
	//     以 rename 存檔的編輯器、Kubernetes ConfigMap 的 symlink 切換都偵測得到；
	//   - etcd 的 key 或前綴底下有變動。
	// 環境變數在程式執行中不會改變。ctx 結束時 Watch 回傳 nil；
	// 沒有可監看的來源，或監看中斷時，回傳錯誤。
	go func() {
		if err := loader.Watch(ctx); err != nil {
			log.Error("config watch stopped", "error", err)
		}
	}()

	// loader.Current() 回傳最新的設定，所有 goroutine 共用同一份：只能讀，不能改。
	serve(ctx, &db, func() int { return loader.Current().MaxItems })
}

// serve 代表應用程式本身。每個 request 各呼叫一次 db.Load() 和 maxItems()，
// 所以同一個 request 只看到一個版本，下一個 request 看到最新版本。
func serve(ctx context.Context, db *atomic.Pointer[gorm.DB], maxItems func() int) {
	<-ctx.Done()
}
```

Redis 的舊 client 請在獨立的 goroutine 裡關閉（`go stale.Close()`）：go-redis 關閉一個從沒連上的 client 大約要 2 秒。

### 10 把設定注入各層

**以前**，節錄自 gin-vue-admin（[config.yaml](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/config.yaml#L3-L8)、[global/global.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/global/global.go)、[service/system/sys_user.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/service/system/sys_user.go)、[utils/jwt.go](https://github.com/flipped-aurora/gin-vue-admin/blob/e8d675c8911c78e4aa602c023d41f3486d3a61d9/server/utils/jwt.go)）：

```yaml
# config.yaml
jwt:
    signing-key: qmPlus
    expires-time: 7d          # 字串，到產生 token 的地方才用 utils.ParseDuration 解析
    buffer-time: 1d
    issuer: qmPlus
```

```go
// global/global.go
var (
	GVA_DB     *gorm.DB
	GVA_DBList map[string]*gorm.DB
	GVA_REDIS  redis.UniversalClient
	GVA_CONFIG config.Server
	GVA_LOG    *zap.Logger
	// …
)

// service/system/sys_user.go
err = global.GVA_DB.Create(&u).Error

// utils/jwt.go
ep, _ := ParseDuration(global.GVA_CONFIG.JWT.ExpiresTime)
```

| | gin-vue-admin | loadconf |
|---|---|---|
| 一層拿到什麼 | 什麼都不拿：直接讀 `global` package | 自己的 `Config`，以及它用到的連線 |
| 它依賴 | 整份 `config.Server` 和所有連線 | 只有自己的型別 |
| 它的測試 | 先設好全域變數 | 直接傳值：`Config{MaxItems: 2}` |
| 不合法的值 | 用到時才解析；`ParseDuration` 的錯誤被丟掉 | `main` 載入時依欄位型別解碼，並由 `validate` 檢查 |

**用 loadconf**，和範例 9 的差別：不再把整份 `Config` 傳來傳去。每一層宣告自己需要的設定，由 `main` 組起來。

```yaml
# configs/app.yaml：每一層一個區段，名稱就是 main 組合它時用的欄位
mysql:
  host: 127.0.0.1
  user: app
  database: shop
order:
  max_items: 50             # main 載入時由 validate:"min=1" 檢查
  timeout: 2s               # 解碼成 time.Duration；寫 "2 seconds" 會讓 Load 失敗
```

`order/order.go`：

```go
// Package order 是應用程式的其中一層。它宣告自己需要的設定，
// 但不知道設定從哪裡來。
package order

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"
)

// Config 是這一層的設定。main 載入整棵設定時，這裡的預設值和規則
// 一併生效，錯誤會帶完整路徑（order.max_items: ...）。
// 跨欄位的規則就加一個 Validate() error 方法。
type Config struct {
	MaxItems int           `default:"100" validate:"min=1"`
	Timeout  time.Duration `default:"3s"`
}

type Order struct {
	ID    uint
	Items int
}

// Repo 拿到的是連線，不是連線設定。
type Repo struct {
	db func() *gorm.DB // 用函式，才拿得到重新連線（範例 9）之後的新連線
}

func NewRepo(db func() *gorm.DB) *Repo { return &Repo{db: db} }

func (r *Repo) Create(ctx context.Context, o *Order) error {
	return r.db().WithContext(ctx).Create(o).Error
}

// Service 以函式取得設定，重新載入後才看得到新值。
// 執行中不會變的設定，直接傳值即可。
type Service struct {
	cfg  func() Config
	repo *Repo
}

func NewService(cfg func() Config, repo *Repo) *Service { return &Service{cfg: cfg, repo: repo} }

var ErrTooManyItems = errors.New("too many items")

func (s *Service) Place(ctx context.Context, items int) error {
	cfg := s.cfg() // 每次呼叫只讀一次，同一次呼叫只看到一個版本
	if items > cfg.MaxItems {
		return ErrTooManyItems
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	return s.repo.Create(ctx, &Order{Items: items})
}
```

`main.go`：

```go
package main

import (
	"context"
	"log"

	"gorm.io/gorm"

	"example.com/app/order"

	"github.com/linzeyan/loadconf/config"
	"github.com/linzeyan/loadconf/connector/conn_gorm"
)

// Config 只負責組合各層宣告的設定。
type Config struct {
	MySQL config.MySQL
	Order order.Config // key 為 order.max_items、order.timeout
}

func main() {
	ctx := context.Background()
	loader := config.New[Config](config.From(config.Profile("app"), config.Env("APP")))
	cfg, err := loader.Load(ctx)
	if err != nil {
		log.Fatal(err)
	}
	db, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn_gorm.Close(db)

	// 每一層只拿到自己的值或連線，不傳 loader，也不傳整份 Config：
	// 這樣每一層只依賴自己的型別。
	repo := order.NewRepo(func() *gorm.DB { return db })
	svc := order.NewService(func() order.Config { return loader.Current().Order }, repo)
	go loader.Watch(ctx) // 錯誤處理同範例 9

	_ = svc // 交給 HTTP 或 gRPC 那一層
}
```

`order/order_test.go`：

```go
// 測試單一層時直接給值：不需要設定檔，也不需要 loader。
func TestPlaceRejectsTooManyItems(t *testing.T) {
	s := NewService(func() Config { return Config{MaxItems: 2} }, nil)
	if err := s.Place(context.Background(), 3); err != ErrTooManyItems {
		t.Fatalf("err = %v", err)
	}
}
```

### 11 自訂設定檔路徑，沿用既有的 struct tag

**以前**，節錄自 [etcd](https://github.com/etcd-io/etcd)（[etcd.conf.yml.sample](https://github.com/etcd-io/etcd/blob/1573d59416efa220421c451f5266b24a5d8374ef/etcd.conf.yml.sample#L15-L43)、[server/etcdmain/config.go](https://github.com/etcd-io/etcd/blob/1573d59416efa220421c451f5266b24a5d8374ef/server/etcdmain/config.go#L136-L150)、[server/embed/config.go](https://github.com/etcd-io/etcd/blob/1573d59416efa220421c451f5266b24a5d8374ef/server/embed/config.go#L461-L476)）：

```yaml
# etcd.conf.yml.sample
# Time (in milliseconds) of a heartbeat interval.
heartbeat-interval: 100

# Time (in milliseconds) for an election to timeout.
election-timeout: 1000

# List of comma separated URLs to listen on for peer traffic.
listen-peer-urls: http://localhost:2380

# List of comma separated URLs to listen on for client traffic.
listen-client-urls: http://localhost:2379

# List of this member's client URLs to advertise to the public.
# The URLs needed to be a comma-separated list.
advertise-client-urls: http://localhost:2379
```

```go
// server/etcdmain/config.go
fs.StringVar(&cfg.configFile, "config-file", "", "Path to the server configuration file. Note that if a configuration file is provided, other command line flags and environment variables will be ignored.")
// …
if cfg.configFile == "" {
	cfg.configFile = os.Getenv(flags.FlagToEnv("ETCD", "config-file"))
}
if cfg.configFile != "" {
	err = cfg.configFromFile(cfg.configFile)
} else {
	err = cfg.configFromCmdLine()
}

// server/embed/config.go
type configJSON struct {
	ListenPeerURLs      string `json:"listen-peer-urls"`
	ListenClientURLs    string `json:"listen-client-urls"`
	AdvertiseClientURLs string `json:"advertise-client-urls"`
	// …
}

func (cfg *configYAML) configFromFile(path string) error {
	b, err := os.ReadFile(path)
	// …
	err = yaml.Unmarshal(b, cfg)
	// …
	if cfg.configJSON.ListenPeerURLs != "" {
		u, err := types.NewURLs(strings.Split(cfg.configJSON.ListenPeerURLs, ","))
		if err != nil {
			fmt.Fprintf(os.Stderr, "unexpected error setting up listen-peer-urls: %v\n", err)
			os.Exit(1)
		}
		cfg.Config.ListenPeerUrls = u
	}
	// … 同樣的區塊還有五份，每個 URL 清單一份；advertise-client-urls 那份
	// 出錯時印的是 "advertise-peer-urls"
}
```

| | etcd | loadconf |
|---|---|---|
| 路徑 | `--config-file`，其次 `$ETCD_CONFIG_FILE` | 自己的 flag，傳給 `config.File` |
| struct tag | `json` tag，經 `sigs.k8s.io/yaml` 讀取 | 同一組 `json` tag，加上 `config.WithTagName("json")` |
| URL 清單 | 逗號分隔的字串，載入後才切開、解析，每個清單複製一份區塊 | `[]string`，可以寫成 YAML 清單或逗號分隔的字串；`validate:"dive,url"` 逐項檢查 |
| URL 寫錯 | 在回傳 `error` 的函式裡 `os.Exit(1)`；第一個寫錯的清單就讓程序結束 | `Load` 一次回傳所有寫錯的 URL，各帶自己的 key |

**用 loadconf**，和範例 1 的差別：路徑來自 flag，struct 沿用 `json` tag 已經宣告好的 key 名稱。設定檔不用改。

```yaml
# /etc/etcd/etcd.conf.yml：和以前同一份檔案
heartbeat-interval: 100
election-timeout: 1000
listen-peer-urls: http://localhost:2380
listen-client-urls: http://localhost:2379,http://10.0.0.5:2379   # 逗號分隔的字串照樣可以用
advertise-client-urls: http://localhost:2379
```

```go
package main

import (
	"context"
	"flag"
	"log"

	"github.com/linzeyan/loadconf/config"
)

// json tag 決定 key 名稱，所以既有的設定檔原樣就能載入。tag 裡沒寫 key 的
// 欄位改用 snake_case。
type ServerConfig struct {
	HeartbeatInterval   int      `json:"heartbeat-interval" default:"100" validate:"min=1"` // 毫秒
	ElectionTimeout     int      `json:"election-timeout" default:"1000" validate:"min=1"`
	ListenPeerURLs      []string `json:"listen-peer-urls" validate:"min=1,dive,url"`
	ListenClientURLs    []string `json:"listen-client-urls" validate:"min=1,dive,url"`
	AdvertiseClientURLs []string `json:"advertise-client-urls" validate:"dive,url"`
}

func main() {
	path := flag.String("config-file", "/etc/etcd/etcd.conf.yml", "path to the configuration file")
	flag.Parse()

	// 設定檔裡對不到欄位的 key（例如 etcd 完整範例裡的 data-dir）會記一筆
	// 警告；config.WithStrict() 會讓它變成錯誤。
	cfg, err := config.Load[ServerConfig](context.Background(),
		config.WithTagName("json"),
		config.From(config.File(*path)),
	)
	if err != nil {
		// 一次列出所有寫錯的項目，例如
		//   config: invalid: listen-peer-urls[1]: does not satisfy "url"
		log.Fatal(err)
	}
	log.Printf("client URLs: %v", cfg.ListenClientURLs) // [http://localhost:2379 http://10.0.0.5:2379]
}
```

`File` 的選項：

```go
config.File(path, config.FileFormat("yaml")) // 副檔名看不出格式：etcd.conf、app.cfg
config.File(path, config.Optional())         // 檔案不存在時當成空的，而不是失敗
config.WithTagName("yaml")                   // key 名稱改讀 yaml tag，不讀 config tag
```

### 12 自訂格式

**以前**，節錄自 [Gitea](https://github.com/go-gitea/gitea)（[custom/conf/app.example.ini](https://github.com/go-gitea/gitea/blob/8465bed99464c5ef4abc8e0a6944911d1c5ef358/custom/conf/app.example.ini#L58-L89)、[modules/setting/server.go](https://github.com/go-gitea/gitea/blob/8465bed99464c5ef4abc8e0a6944911d1c5ef358/modules/setting/server.go#L151-L224)、[modules/setting/config_provider.go](https://github.com/go-gitea/gitea/blob/8465bed99464c5ef4abc8e0a6944911d1c5ef358/modules/setting/config_provider.go#L113-L127)），用 [gopkg.in/ini.v1](https://github.com/go-ini/ini) 讀 `app.ini`：

```ini
; custom/conf/app.example.ini：預設值以註解的形式寫在這裡
[server]
;; The protocol the server listens on. One of "http", "https", "http+unix", "fcgi" or "fcgi+unix".
;PROTOCOL = http
;HTTP_ADDR = 0.0.0.0
;; The port to listen on for "http" or "https" protocol. Leave empty when using a unix socket.
;HTTP_PORT = 3000
;CERT_FILE = https/cert.pem
;KEY_FILE = https/key.pem
;GRACEFUL_HAMMER_TIME = 60s
```

```go
// modules/setting/server.go：每個 key 一行，預設值再寫一次
HTTPAddr = sec.Key("HTTP_ADDR").MustString("0.0.0.0")
HTTPPort = sec.Key("HTTP_PORT").MustString("3000")
protocolCfg := sec.Key("PROTOCOL").String()
switch protocolCfg {
case "", "http":
	Protocol = HTTP
case "https":
	Protocol = HTTPS
	CertFile = sec.Key("CERT_FILE").String()
	KeyFile = sec.Key("KEY_FILE").String()
	// …
}
GracefulHammerTime = sec.Key("GRACEFUL_HAMMER_TIME").MustDuration(60 * time.Second)

// modules/setting/config_provider.go
func (k *iniConfigKey) MustDuration(defaultVal ...time.Duration) time.Duration {
	s := k.String()
	v, err := strconv.ParseInt(s, 10, 64)
	if err == nil {
		d := time.Duration(v) * time.Second
		k.key.SetValue(d.String())
		return d
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		d = util.OptionalArg(defaultVal)
	}
	k.key.SetValue(d.String())
	return d
}
```

| | Gitea | loadconf |
|---|---|---|
| 讀取 | 每個 key 一行 `sec.Key(…).MustXxx(…)`，寫進 package 變數 | 一個 struct；格式只要產生一棵樹 |
| 預設值 | 寫兩次：`app.example.ini` 的註解一次，`MustXxx` 的參數一次 | 一次，寫在 `default` tag |
| 值不合法 | `GRACEFUL_HAMMER_TIME = 60x` 不吭一聲地變成 60s | `Load` 失敗：`server.graceful_hammer_time: invalid duration "60x"` |
| port | 字串 | `int`，由 `validate` 檢查 |

**用 loadconf**，和範例 1 的差別：格式註冊一次，之後 `File` 和 `Profile` 就像接受 `.yaml` 一樣接受 `.ini`。loadconf 不依賴任何 INI 函式庫；parser 由你提供，這裡用 gopkg.in/ini.v1 寫。

```ini
; custom/conf/app.ini：key 和欄位比對不分大小寫，所以 HTTP_PORT 就是 http_port
[server]
PROTOCOL = https
HTTP_PORT = 3000
CERT_FILE = /etc/gitea/cert.pem
KEY_FILE = /etc/gitea/key.pem
GRACEFUL_HAMMER_TIME = 60s
```

```go
package main

import (
	"context"
	"log"
	"maps"
	"time"

	"gopkg.in/ini.v1"

	"github.com/linzeyan/loadconf/config"
)

type Config struct {
	Server struct {
		Protocol           string        `default:"http" validate:"oneof=http https"`
		HTTPAddr           string        `default:"0.0.0.0"`
		HTTPPort           int           `default:"3000" validate:"min=1,max=65535"`
		CertFile           string
		KeyFile            string
		GracefulHammerTime time.Duration `default:"60s"`
	}
}

// parseINI 把 section 轉成 map，值一律是字串。loadconf 會依欄位型別轉換
// 這些字串，和處理環境變數的方式相同。
func parseINI(data []byte) (map[string]any, error) {
	f, err := ini.Load(data)
	if err != nil {
		return nil, err
	}
	out := map[string]any{}
	for _, sec := range f.Sections() {
		m := map[string]any{}
		for _, k := range sec.Keys() {
			m[k.Name()] = k.Value()
		}
		if sec.Name() == ini.DefaultSection {
			maps.Copy(out, m) // 第一個 [section] 之前的 key
		} else {
			out[sec.Name()] = m
		}
	}
	return out, nil
}

func main() {
	// 在第一次 Load 之前註冊。再註冊一次 "yaml" 或 ".yml" 會取代內建的 parser。
	config.RegisterFormat("ini", parseINI, ".ini")

	cfg, err := config.Load[Config](context.Background(),
		config.From(config.File("custom/conf/app.ini")))
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("listening on %s:%d", cfg.Server.HTTPAddr, cfg.Server.HTTPPort)
}
```

所有以格式名稱指定的來源都共用同一個 parser：`config.Bytes("ini", data)`，以及註冊副檔名之後的 `etcd.Key(cli, "/gitea/app.ini")`。

### 13 自訂型別與檢查

**以前**，節錄自 [Dex](https://github.com/dexidp/dex)（[config.yaml.dist](https://github.com/dexidp/dex/blob/b02ead0ba87a320f3328c6860ea45f5b6314e6bd/config.yaml.dist#L50-L96)、[cmd/dex/config.go](https://github.com/dexidp/dex/blob/b02ead0ba87a320f3328c6860ea45f5b6314e6bd/cmd/dex/config.go#L90-L132)、[cmd/dex/serve.go](https://github.com/dexidp/dex/blob/b02ead0ba87a320f3328c6860ea45f5b6314e6bd/cmd/dex/serve.go#L314-L415)）：

```yaml
# config.yaml.dist
web:
  http: 127.0.0.1:5556

  # Uncomment to enable HTTPS endpoint.
  # https: 127.0.0.1:5554
  # tlsCert: /etc/dex/tls.crt
  # tlsKey: /etc/dex/tls.key
  # tlsMinVersion: 1.2
  # tlsMaxVersion: 1.3

# Expiration configuration for tokens, signing keys, etc.
# expiry:
#   deviceRequests: "5m"
#   idTokens: "24h"
```

```go
// cmd/dex/config.go
type Expiry struct {
	IDTokens       string `json:"idTokens"`
	AuthRequests   string `json:"authRequests"`
	DeviceRequests string `json:"deviceRequests"`
	// …
}

func (c Config) Validate() error {
	checks := []struct {
		bad    bool
		errMsg string
	}{
		{c.Web.HTTP == "" && c.Web.HTTPS == "", "must supply a HTTP/HTTPS  address to listen on"},
		{c.Web.HTTPS != "" && c.Web.TLSCert == "", "no cert specified for HTTPS"},
		{c.Web.HTTPS != "" && c.Web.TLSKey == "", "no private key specified for HTTPS"},
		{c.Web.TLSMinVersion != "" && c.Web.TLSMinVersion != "1.2" && c.Web.TLSMinVersion != "1.3", "supported TLS versions are: 1.2, 1.3"},
		{c.Web.TLSMaxVersion != "" && c.Web.TLSMaxVersion != "1.2" && c.Web.TLSMaxVersion != "1.3", "supported TLS versions are: 1.2, 1.3"},
		{c.Web.TLSMaxVersion != "" && c.Web.TLSMinVersion != "" && c.Web.TLSMinVersion > c.Web.TLSMaxVersion, "TLSMinVersion greater than TLSMaxVersion"},
		// … gRPC 的 TLS 再檢查一次同樣的項目
	}
	// …
}

// cmd/dex/serve.go：時間長度在用到的地方才解析，那時 storage 已經開啟了
idTokensValidFor := 24 * time.Hour // default
if c.Expiry.IDTokens != "" {
	var err error
	idTokensValidFor, err = time.ParseDuration(c.Expiry.IDTokens)
	if err != nil {
		return fmt.Errorf("invalid config value %q for id token expiry: %v", c.Expiry.IDTokens, err)
	}
}
// … AuthRequests 和 DeviceRequests 也是同樣的區塊

allowedTLSVersions := map[string]int{ // 為了轉換，版本清單又寫一次
	"1.2": tls.VersionTLS12,
	"1.3": tls.VersionTLS13,
}
```

| | Dex | loadconf |
|---|---|---|
| 時間長度 | 字串，在用到的地方才解析；「解析再包錯誤」的區塊寫了三次 | `time.Duration` 欄位，由 `Load` 解碼 |
| 時間長度寫錯 | storage 開啟之後才回報 | 任何東西開啟之前 `Load` 就失敗 |
| 預設值 | `serve.go` 裡的 `24 * time.Hour // default`；struct 上看不到 | 欄位上的 `default:"24h"` |
| TLS 版本 | `Validate` 以字串接受，`serve.go` 再用第二份清單轉換 | 一個型別：`UnmarshalText` 同時接受和轉換 |
| 錯誤訊息 | 沒有 key：`supported TLS versions are: 1.2, 1.3` 對應四個欄位 | 每個錯誤都帶 key 的路徑 |

**用 loadconf**，和範例 1 的差別：欄位型別自己解碼；只關於單一值的規則放在 `validate` tag，牽涉多個欄位的規則放在 `Validate` 方法。

```yaml
# configs/app.yaml
web:
  http: 127.0.0.1:5556
  https: 127.0.0.1:5554
  tls_cert: /etc/dex/tls.crt
  tls_key: /etc/dex/tls.key
  tls_min_version: 1.2       # 由 TLSVersion.UnmarshalText 解碼
expiry:
  id_tokens: 24h
  device_requests: 5m
```

```go
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/linzeyan/loadconf/config"
)

// TLSVersion 把 "1.2" 或 "1.3" 解碼成 crypto/tls 的常數：允許的版本清單和
// 轉換是同一段程式。實作 encoding.TextUnmarshaler 的型別，可以從任何來源的
// 字串解碼。
type TLSVersion uint16

func (v *TLSVersion) UnmarshalText(b []byte) error {
	switch string(b) {
	case "1.2":
		*v = tls.VersionTLS12
	case "1.3":
		*v = tls.VersionTLS13
	default:
		return fmt.Errorf("unsupported TLS version %q (want 1.2 or 1.3)", b)
	}
	return nil
}

type Web struct {
	HTTP          string     `validate:"omitempty,hostname_port"`
	HTTPS         string     `validate:"omitempty,hostname_port"`
	TLSCert       string
	TLSKey        string
	TLSMinVersion TLSVersion `default:"1.2"`
	TLSMaxVersion TLSVersion // 沒設時是 0：用 Go 的預設
}

// Validate 放跨欄位的規則。它在解碼和 validate tag 之後執行；回傳的每個
// 錯誤都掛在這個 struct 的 key（web）底下。
func (w Web) Validate() error {
	var errs []error
	if w.HTTP == "" && w.HTTPS == "" {
		errs = append(errs, errors.New("set http, https or both"))
	}
	if w.HTTPS != "" && (w.TLSCert == "" || w.TLSKey == "") {
		errs = append(errs, errors.New("https needs tls_cert and tls_key"))
	}
	if w.TLSMaxVersion != 0 && w.TLSMinVersion > w.TLSMaxVersion {
		errs = append(errs, errors.New("tls_min_version is above tls_max_version"))
	}
	return errors.Join(errs...)
}

type Expiry struct {
	IDTokens       time.Duration `default:"24h" validate:"min=1m"`
	AuthRequests   time.Duration `default:"24h" validate:"min=1m"`
	DeviceRequests time.Duration `default:"5m" validate:"min=1m"`
}

type Config struct {
	Web    Web
	Expiry Expiry
}

func main() {
	cfg, err := config.Load[Config](context.Background(), config.From(config.Profile("app")))
	if err != nil {
		// 先解碼；每個階段都一次列出該階段的所有問題，各帶 key 的路徑：
		//   config: decode: web.tls_min_version: unsupported TLS version "1.1" (want 1.2 or 1.3)
		// 所有值都解碼成功後，才檢查規則：
		//   config: invalid: web: https needs tls_cert and tls_key
		//   expiry.id_tokens: does not satisfy "min=1m"
		log.Fatal(err)
	}
	log.Printf("id tokens valid for %s", cfg.Expiry.IDTokens)
}
```

需要寫程式的規則，放在相關型別的方法裡：

| 方法 | 何時執行 | 用途 |
|---|---|---|
| `UnmarshalText([]byte) error` | 解碼字串時 | 寫成一個字串的值：版本、等級、位址（`netip.Addr` 本來就有） |
| `UnmarshalConfig(any) error` | 解碼時，拿到原始的值：map、清單、字串、數字 | 有好幾種寫法的值，例如 `"5s"` 或 `{min: 1s, max: 5s}` |
| `SetDefaults()` | 解碼之前、`default` tag 之後 | 要計算的預設值，例如取自主機名稱 |
| `Validate() error` | 解碼和 `validate` tag 之後 | 跨欄位的規則 |

`validate` 的規則列在 [Struct tag](#struct-tag)。

### 14 自訂來源

**以前**，節錄自 [CDS](https://github.com/ovh/cds)（[docs/content/hosting/configuration.md](https://github.com/ovh/cds/blob/557c0b78924e38d064df907f4849c0a3d96d8470/docs/content/hosting/configuration.md#L55-L89)、[engine/config.go](https://github.com/ovh/cds/blob/557c0b78924e38d064df907f4849c0a3d96d8470/engine/config.go#L253-L306)、[engine/config_vault.go](https://github.com/ovh/cds/blob/557c0b78924e38d064df907f4849c0a3d96d8470/engine/config_vault.go#L35-L52)）。整份 TOML 存成一個 Consul key 或一個 Vault secret：

```bash
# docs/content/hosting/configuration.md
$ consul kv put cds/config.api.toml -
<PASTE YOUR CONFIGURATION>
<ENDS WITH CTRL-D>
Success! Data written to: cds/config.api.toml

$ $PATH_TO_CDS/engine start api --remote-config localhost:8500 --remote-config-key cds/config.api.toml

# 或
$ myConfig=`cat conf.toml`
$ vault write secret/cds/conf data=$myConfig
$ $PATH_TO_CDS/engine start api --vault-addr=http://myvault.com  --vault-token=XXXX
```

```go
// engine/config.go：三種來源選一種
switch {
case remoteCfg != "":
	viper.AddRemoteProvider("consul", remoteCfg, remoteCfgKey)
	viper.SetConfigType("toml")
	if err := viper.ReadRemoteConfig(); err != nil {
		sdk.Exit(err.Error())
	}
case vaultAddr != "" && vaultToken != "":
	// I hope one day vault will be a standard viper remote provider
	s, err := VaultNewSecret(vaultToken, vaultAddr)
	// …
	cfgFileContent, err := s.GetFromVault(vaultConfKey) // "/secret/cds/conf"
	// …
	viper.SetConfigType("toml")
	if err := viper.ReadConfig(bytes.NewBufferString(cfgFileContent)); err != nil {
		sdk.Exit("Unable to read config: %v", err)
	}
// … 或本機檔案
}

// engine/config_vault.go
func (secret *VaultSecret) GetFromVault(s string) (string, error) {
	conf, err := secret.Client.Logical().Read(s)
	if err != nil {
		return "", sdk.WithStack(err)
	} else if conf == nil {
		log.Warn(context.Background(), "vault> no value found at %q", s)
		return "", nil
	}
	// …
}
```

| | CDS | loadconf |
|---|---|---|
| 來源 | Consul、Vault、檔案三選一，由 `switch` 決定 | 分層：檔案、Consul、環境變數依序逐 key 合併 |
| key 不存在 | Vault：記一筆警告，然後用空的設定 | `Load` 失敗，並寫出是哪個來源 |
| 格式與路徑 | TOML 和 Vault 路徑 `/secret/cds/conf` 都寫死在程式裡 | 來源的欄位 |
| 錯誤 | 每一步都 `sdk.Exit` | 由 `Load` 回傳 |
| token | `--vault-token=XXXX` 放在命令列，`ps` 看得到 | 環境變數 `CONSUL_HTTP_TOKEN`，以 header 送出 |

**用 loadconf**，和範例 9 的差別：有 `Load` 和 `String` 的型別就是一個來源；再加上 `Watch`，就能參與熱更新。這個來源透過 Consul 的 HTTP API 讀一個 key，所以不需要 Consul client。

```bash
# Consul 裡的文件放執行中會被維運調整的設定。
consul kv put order-service/prod.toml - <<'EOF'
max_items = 50
[log]
level = "debug"
EOF
```

```go
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"

	"github.com/linzeyan/loadconf/config"
)

// consulKey 讀一個存了整份文件的 Consul KV key。
type consulKey struct {
	addr   string // 例如 http://127.0.0.1:8500
	key    string // 例如 order-service/prod.toml
	format string // "toml"：key 的內容交給 config.Parse 解析
	token  string // ACL token，或 ""
}

func (c *consulKey) String() string { return "consul(" + c.key + ")" }

func (c *consulKey) Load(ctx context.Context) (map[string]any, error) {
	data, _, err := c.get(ctx, "")
	if err != nil {
		return nil, err
	}
	return config.Parse(c.format, data)
}

// Watch 一直執行到 ctx 結束。每個請求都是 Consul 的 blocking query：key 的
// index 超過上一次時回傳，或五分鐘後以同樣的 index 回傳。多呼叫一次 changed
// 沒有關係：loader 會比較重新載入的設定和目前的設定。
func (c *consulKey) Watch(ctx context.Context, changed func()) error {
	_, index, err := c.get(ctx, "")
	for err == nil {
		var next string
		if _, next, err = c.get(ctx, index); err == nil && next != index {
			index = next
			changed()
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func (c *consulKey) get(ctx context.Context, index string) ([]byte, string, error) {
	url := c.addr + "/v1/kv/" + c.key + "?raw"
	if index != "" {
		url += "&wait=5m&index=" + index
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, "", err
	}
	if c.token != "" {
		req.Header.Set("X-Consul-Token", c.token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK { // 404：key 不存在
		return nil, "", fmt.Errorf("GET /v1/kv/%s: %s", c.key, resp.Status)
	}
	data, err := io.ReadAll(resp.Body)
	return data, resp.Header.Get("X-Consul-Index"), err
}

type Config struct {
	Log      config.Log
	MaxItems int `default:"100"`
}

func main() {
	ctx := context.Background()
	loader := config.New[Config](config.From(
		config.Profile("app"), // 進版控的設定
		&consulKey{
			addr:   "http://127.0.0.1:8500",
			key:    "order-service/prod.toml",
			format: "toml",
			token:  os.Getenv("CONSUL_HTTP_TOKEN"),
		},
		config.Env("APP"), // 密碼
	))
	cfg, err := loader.Load(ctx)
	if err != nil {
		// 例如 config: load consul(order-service/prod.toml): GET /v1/kv/order-service/prod.toml: 404 Not Found
		log.Fatal(err)
	}
	log.Printf("max items: %d", cfg.MaxItems)
	// 對這個 key 執行 `consul kv put` 會重新載入設定，和檔案變更一樣
	// （範例 9）。
	go loader.Watch(ctx)
	// …
}
```

文件不在檔案裡時，可以用內建的來源：

```go
//go:embed defaults.yaml
var defaults []byte

config.From(
	config.Bytes("yaml", defaults),                  // 編進執行檔的預設值
	config.File("/etc/app/app.yaml", config.Optional()),
)

// 測試裡：完全不需要檔案的設定
cfg, err := config.Load[Config](ctx, config.From(config.Map(map[string]any{
	"max_items": 2,
	"log":       map[string]any{"level": "debug"},
})))
```

## 參考

### 來源與優先順序

```go
cfg, err := config.Load[Config](ctx, config.From(
	config.Profile("app"),                                 // configs/app.yaml + configs/app.$ENV.yaml
	config.File("/etc/app/extra.toml", config.Optional()), // .json .yaml .yml .toml，或註冊過的格式；Optional：可以不存在
	config.DotEnv(".env", "APP", config.DotEnvOptional()), // 名稱規則同 Env
	etcd.Prefix(cli, "/order-service/prod/"),              // /order-service/prod/mysql/main/host -> mysql.main.host
	config.Env("APP"),                                     // 真正的環境變數
))
// 後面的來源蓋過前面的：map 逐個 key 合併，Named 的實例依名稱合併。
// 有 env tag 的欄位在所有來源之後才設定。
// 另外還有 config.Bytes("yaml", data) 和 config.Map(m)，給測試或程式內建的
// 預設值用。自訂來源實作 config.Source；要參與熱更新，再實作
// config.WatchableSource（範例 14）。
// config.RegisterFormat("ini", parse, ".ini") 新增格式（範例 12）；
// 副檔名看不出格式的檔案用 config.FileFormat("yaml") 指定。
```

### 哪些來源會看 ENV

只有 `Profile` 會看 `ENV`。其他來源讀的都是你給的路徑、前綴或 key；要依環境切換，就把環境放進路徑或 key。

| 來源 | 會不會看 `ENV` | 怎麼依環境切換 |
|---|---|---|
| `config.Profile("app")` | 會：先讀 `app.yaml` 再讀 `app.$ENV.yaml`；`$CONFIG_PATH` 有值時只讀那個檔 | 檔名 |
| `config.File(path)` | 不會 | 自己組的路徑 |
| `config.Env("APP")`、`config.DotEnv` | 不會 | 各環境部署時給的值 |
| `etcd.Key`、`etcd.Prefix` | 不會 | key：`"/order-service/"+env+"/"` |
| `env` tag | 不會 | 各環境部署時給的值 |

### 環境變數的名稱

```bash
# config.Env("APP") 讀取 APP_ 開頭的變數。「__」分隔層級，單一個「_」留在 key 裡。
# 分隔符號可以用 config.EnvSeparator 改。
APP_PORT=9090                          # port
APP_MYSQL__MAIN__PASSWORD=s3cret       # mysql.main.password
APP_MYSQL__MAIN__CONN_MAX_LIFETIME=10m # mysql.main.conn_max_lifetime
APP_REDIS__ADDRS=r1:6379,r2:6379       # 清單：以逗號分隔
APP_MYSQL__REPORT__HOST=10.0.0.3       # 新增實例 report
APP_MYSQL__MAIN__PARAMS__PARSETIME=1   # map 的 key 進來會變成小寫：parsetime
# 空值視為沒設定。對不到欄位的變數直接忽略，不會有警告，WithStrict 也不例外：
# 環境裡本來就有很多無關的變數。
```

### Struct tag

```go
type Config struct {
	Port    int             `default:"8080" env:"PORT"` // env：在所有來源之後讀取 $PORT
	Timeout time.Duration   `default:"5s"`              // duration 要寫成字串："500ms"、"5m"
	Buffer  config.ByteSize `default:"64MiB"`           // 64MiB = 64×1024²，64MB = 64×1000²
	Hosts   []string        `validate:"min=1,dive,hostname_port"` // 規則見下表
	Token   config.Secret   // 印出來是 ******；Token.Value() 才是原文
	GRPC    GRPCConfig      `env-prefix:"GRPC_"`        // GRPCConfig 裡 env tag 的前綴
	Legacy  string          `config:"legacy_name"`      // 指定 key；"-" 表示略過這個欄位
}
// 型別可以實作 SetDefaults()、Validate() error 或 UnmarshalConfig(any) error
// 介入載入流程（範例 13）。實作 encoding.TextUnmarshaler 的型別（例如
// netip.Addr）可以從字串解碼。config.WithTagName("yaml") 改讀 yaml tag，
// 不讀 config tag（範例 11）。
```

`validate` 放以逗號分隔的規則，在解碼之後檢查。一個欄位只回報第一條沒通過的規則。規則名稱寫錯，或參數不符合欄位型別時，不論值是什麼 `Load` 都會失敗，打錯字不會讓檢查默默失效。

| 規則 | 通過的條件 |
|---|---|
| `required` | 有設值：不是零值、不是空的、不是 nil 指標 |
| `omitempty` | 一律通過；值是空的時候，後面的規則都略過 |
| `min=n`、`max=n`、`len=n`、`gt=n`、`gte=n`、`lt=n`、`lte=n` | 字串（以字元計）、slice、map 比長度；數字、`time.Duration`、`config.ByteSize` 比值本身，所以可以寫 `min=1s`、`max=64MiB`。`gte` 等同 `min`，`lte` 等同 `max` |
| `oneof=a b c` | 值是以空白分隔的其中一個 |
| `url` | 有 scheme，且有 host 或 path 的絕對 URL：`https://host/path`、`file:///tmp/x` |
| `hostname_port` | `host:port` 或 `:port`，port 在 1 到 65535 之間 |
| `ip`、`cidr` | IPv4 或 IPv6 位址；`10.0.0.0/8` 這種網段 |
| `dive` | 後面的規則套用到 slice 或 map 的每個元素 |

`Secret` 以它裝的字串檢查。slice、map、`Named` 裡的 struct，它們欄位上的規則不需要 `dive` 也會檢查。需要寫程式的規則（例如某個欄位取決於另一個欄位）放在 `Validate() error` 方法裡。

### Open 與 New

```go
rdb, err := conn_redis.Open(ctx, cfg.Redis) // 建立後在 ping_timeout 內確認；失敗時先關閉再回傳錯誤
rdb, err := conn_redis.New(cfg.Redis)       // 只建立，不做網路 I/O；第一次使用時才連線
o, err := conn_redis.Options(cfg.Redis)     // driver 原生的設定，給自己建 client 時使用
```

driver 無法「只建立、不連線」時，connector 就沒有 `New`；HTTP API client 沒有連線可以確認，就沒有 `Open`。

| connector | Open | New | 轉成 driver 設定 |
|---|---|---|---|
| `conn_sql` | `OpenMySQL`、`OpenPostgres` | `NewMySQL`、`NewPostgres` | `MySQLConfig`、`PostgresConfig`、`PostgresConnString` |
| `conn_mssql` | `Open` | `New` | `Config`、`Connector` |
| `conn_oracle` | `Open` | `New` | `URL`、`Connector` |
| `conn_sqlite` | `Open` | `New` | `DSN` |
| `conn_trino` | `Open` | `New` | `DSN` |
| `conn_clickhouse` | `Open`（原生 API）、`OpenDB`（database/sql） | `New`、`NewDB` | `Options`、`Connector` |
| `conn_gorm` | `OpenMySQL`、`OpenPostgres` | 無：`gorm.Open` 初始化 dialector 時可能就會連線（MySQL 會查詢 server 版本） | |
| `conn_gorm_mssql`、`conn_gorm_sqlite` | `Open` | 無：同 `conn_gorm` | |
| `conn_redis` | `Open` | `New` | `Options` |
| `conn_mongo` | `Open`、`OpenDatabase` | `New` | `ClientOptions` |
| `conn_cassandra`、`conn_scylla` | `Open` | 無：gocql 建立 session 時就會連線 | `ClusterConfig` |
| `conn_es8`、`conn_es9` | `Open` | `New`、`NewTypedClient` | `Config` |
| `conn_opensearch` | `Open` | `New` | `Config` |
| `conn_kafka_franz` | `Open` | `New` | `Options` |
| `conn_kafka_sarama` | `OpenClient`、`OpenSyncProducer`、`OpenAsyncProducer`、`OpenConsumerGroup`、`OpenConsumer`、`OpenClusterAdmin` | 無：sarama 建立 client 時就會連線 | `Config` |
| `conn_mqtt` | `Open` | `New` | `ClientOptions` |
| `conn_mqtt_rest` | 無：HTTP API | `New`、`NewEMQX`、`NewGeneric` | |
| `conn_streamload` | 無：HTTP API | `New` | |

```go
// 每個入口都接受 option，處理設定檔表達不了的東西。
db, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL.MustGet("main"),
	conn_gorm.WithGormConfig(&gorm.Config{PrepareStmt: true}))

// gocql 和 sarama 連線途中無法中斷。ctx 先結束時，Open 立刻回傳 ctx.Err()，
// 之後才建好的 session 或 client 會自動關閉。請給 ctx 期限，或用
// options.connect_timeout（gocql）、options.net.dial_timeout（sarama）
// 限制 driver 本身。
ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
defer cancel()
session, err := conn_cassandra.Open(ctx, cfg.Cassandra)
```

### Connector 一覽

#### SQL

```go
import (
	"github.com/linzeyan/loadconf/connector/conn_gorm"
	"github.com/linzeyan/loadconf/connector/conn_gorm_mssql"
	"github.com/linzeyan/loadconf/connector/conn_gorm_sqlite"
	"github.com/linzeyan/loadconf/connector/conn_mssql"
	"github.com/linzeyan/loadconf/connector/conn_oracle"
	"github.com/linzeyan/loadconf/connector/conn_sql"
	"github.com/linzeyan/loadconf/connector/conn_sqlite"
)

sqlDB, err := conn_sql.OpenMySQL(ctx, cfg.MySQL.MustGet("main"))       // *sql.DB
pg, err := conn_sql.OpenPostgres(ctx, cfg.Postgres.MustGet("main"))    // 經由 pgx 的 *sql.DB
gdb, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL.MustGet("main"))        // *gorm.DB；沒設定 parseTime 時自動開啟
gpg, err := conn_gorm.OpenPostgres(ctx, cfg.Postgres.MustGet("main"))
mss, err := conn_mssql.Open(ctx, cfg.SQLServer.MustGet("erp"))
gmss, err := conn_gorm_mssql.Open(ctx, cfg.SQLServer.MustGet("erp"))
ora, err := conn_oracle.Open(ctx, cfg.Oracle.MustGet("core"))          // 純 Go，不需要 Instant Client
lite, err := conn_sqlite.Open(ctx, cfg.SQLite.MustGet("local"))        // 不需要 cgo
glite, err := conn_gorm_sqlite.Open(ctx, cfg.SQLite.MustGet("local"))
```

```yaml
# config.MySQL 也適用 TiDB、OceanBase，以及 Doris、StarRocks（連 FE 的 9030）。
# config.Postgres 也適用 CockroachDB、YugabyteDB、Redshift、TimescaleDB、Greenplum。
mysql:
  main:
    dsn: "app@tcp(db1:3306)/shop"   # 或 host、port、user、database
    password: s3cret                # 欄位會蓋過 DSN，例如從 secret store 取得的密碼
    params: {loc: Local}
    max_open_conns: 20
sqlserver:
  erp: {host: mssql, user: sa, password: pw, database: erp, params: {encrypt: "true"}}
oracle:
  core: {host: ora, service: FREEPDB1, user: app, password: pw}
sqlite:
  local: {path: data/app.db}        # 或 ":memory:"
```

#### NoSQL

```go
import (
	"github.com/linzeyan/loadconf/connector/conn_cassandra"
	"github.com/linzeyan/loadconf/connector/conn_mongo"
	"github.com/linzeyan/loadconf/connector/conn_redis"
	"github.com/linzeyan/loadconf/connector/conn_scylla"
)

rdb, err := conn_redis.Open(ctx, cfg.Redis)          // redis.UniversalClient：single、cluster 或 sentinel
mdb, err := conn_mongo.OpenDatabase(ctx, cfg.Mongo)  // *mongo.Database；conn_mongo.Open 回傳 client
cass, err := conn_cassandra.Open(ctx, cfg.Cassandra) // *gocql.Session
scy, err := conn_scylla.Open(ctx, cfg.Scylla)        // 加上下面的 replace 才有 shard-aware
```

```yaml
redis:
  addrs: ["r1:6379", "r2:6379", "r3:6379"]  # 多個位址：cluster；加上 master_name：sentinel
  password: s3cret
mongo:
  uri: "mongodb://m1,m2/?replicaSet=rs0"
  database: shop
scylla:
  hosts: [s1, s2]
  local_dc: dc1
  options: {consistency: LOCAL_QUORUM}      # gocql 要求大寫
```

```
// 使用 conn_scylla 的應用程式，自己的 go.mod 要加這行。沒加仍然能編譯、
// 能連線，但用的是上游 gocql：沒有 shard-aware，Open 也會記一筆警告。
replace github.com/gocql/gocql => github.com/scylladb/gocql v1.19.0
```

#### OLAP

```go
import (
	"github.com/linzeyan/loadconf/connector/conn_clickhouse"
	"github.com/linzeyan/loadconf/connector/conn_streamload"
	"github.com/linzeyan/loadconf/connector/conn_trino"
)

ch, err := conn_clickhouse.Open(ctx, cfg.ClickHouse)     // 原生 API：批次寫入最快
chDB, err := conn_clickhouse.OpenDB(ctx, cfg.ClickHouse) // database/sql
tr, err := conn_trino.Open(ctx, cfg.Trino)               // 用 SELECT 1 確認

// Doris、StarRocks 的大量寫入：用 Stream Load，不要用 INSERT。
// 請求失敗時換下一個 FE、以同一個 label 重試；server 依 label 去重，
// 所以同一批資料最多匯入一次。資料錯誤不重試，回傳帶 ErrorURL 的
// *conn_streamload.LoadError。
sl, err := conn_streamload.New(cfg.Doris) // cfg.Doris 的型別是 config.StreamLoad

res, err := sl.LoadJSON(ctx, "events", rows) // rows：slice，送出時是一個 JSON 陣列
res, err = sl.LoadCSV(ctx, "events", records, conn_streamload.LoadOptions{
	Headers: map[string]string{"columns": "id,name"},
})

w, err := sl.NewWriter("events") // 達到 max_rows、max_bytes 或 flush_interval 時送出
err = w.WriteJSON(ctx, event)
err = w.Close(ctx)

// 兩階段提交。Doris 一個交易只能 Load 一次，StarRocks 可以多次。
// 重試會重送資料，所以 reader 要能 Seek（*bytes.Reader、*os.File）。
tx, err := sl.Begin(ctx, "orders")
if _, err := tx.Load(ctx, bytes.NewReader(data)); err != nil {
	_ = tx.Abort(ctx)
} else {
	err = tx.Commit(ctx)
}
```

```yaml
doris:
  flavor: doris             # 或 starrocks
  addrs: ["fe1:8030", "fe2:8030"]
  database: dw
  password: pw
  headers: {strict_mode: "true"}
```

#### 搜尋

```go
import (
	"github.com/linzeyan/loadconf/connector/conn_es8" // 或 conn_es9
	"github.com/linzeyan/loadconf/connector/conn_opensearch"
)

es, err := conn_es8.Open(ctx, cfg.Elasticsearch)
typed, err := conn_es8.NewTypedClient(cfg.Elasticsearch)
osc, err := conn_opensearch.Open(ctx, cfg.OpenSearch)
```

```yaml
elasticsearch:
  addresses: ["https://es1:9200"]
  api_key: <key>            # 或 username 加 password、service_token、cloud_id
  options: {max_retries: 5, compress_request_body: true}
```

#### 訊息

```go
import (
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/linzeyan/loadconf/connector/conn_kafka_franz"
	"github.com/linzeyan/loadconf/connector/conn_kafka_sarama"
	"github.com/linzeyan/loadconf/connector/conn_mqtt"
	"github.com/linzeyan/loadconf/connector/conn_mqtt_rest"
)

// franz-go：同一個 client 負責 produce 和 consume；設定用 kgo option。
kc, err := conn_kafka_franz.Open(ctx, cfg.Kafka,
	kgo.DefaultProduceTopic("events"), kgo.ProducerBatchCompression(kgo.ZstdCompression()))

// sarama：設定寫在 options。producer 預設是 idempotent，並等待所有 in-sync replica 確認。
prod, err := conn_kafka_sarama.OpenSyncProducer(ctx, cfg.Kafka)
group, err := conn_kafka_sarama.OpenConsumerGroup(ctx, cfg.Kafka)
err = group.Consume(ctx, cfg.Kafka.Consumer.Topics, handler)

// MQTT 3.1.1（Paho）。設了 options.connect_retry 時 Open 會持續重試，請給 ctx 期限。
mc, err := conn_mqtt.Open(ctx, cfg.MQTT)

// EMQX REST API，支援 5.8 到 6.3。
emqx, err := conn_mqtt_rest.NewEMQX(cfg.EMQX)
res, err := emqx.Publish(ctx, conn_mqtt_rest.Message{Topic: "a/b", Payload: []byte("hi"), QoS: 1})
// res.NoSubscribers：已發佈，但沒有任何訂閱者
```

```yaml
kafka:
  brokers: ["k1:9092"]
  consumer: {group: order-service, topics: [orders], initial_offset: earliest}
mqtt:
  brokers: ["tcp://emqx:1883"]
  client_id: order-service
  client_id_random_suffix: true   # 同一服務的多個副本不能共用 client ID，否則會互相踢掉
emqx:
  base_url: http://emqx:18083
  auth: {username: <api-key>, password: <api-secret>}
```

### Logger

```go
import (
	"github.com/linzeyan/loadconf/logger"
	"github.com/linzeyan/loadconf/logger/logger_zap"
	"github.com/linzeyan/loadconf/logger/logger_zerolog"
)

log, err := logger.New(ctx, cfg.Log) // 內嵌 *slog.Logger
defer log.Close()                    // 送出 elasticsearch、otlp 輸出佇列裡剩下的紀錄
log.SetDefault()
// SetDefault 之後開的連線，driver 的 log 都會寫到 log：
//   gorm：失敗的查詢，以及超過 200ms 的查詢
//   MySQL、PostgreSQL：warn 以上
//   MongoDB、Cassandra／Scylla、ClickHouse、Kafka（franz-go）、Stream Load
//   Elasticsearch、OpenSearch：每個請求都記；4xx、5xx 記成 warn

zl, err := logger_zap.New(ctx, cfg.Log)     // 同一份設定與輸出，換成 zap
zr, err := logger_zerolog.New(ctx, cfg.Log) // 或 zerolog
```

```yaml
log:
  level: info                 # trace、debug、info、warn、error；熱更新可以改
  format: json                # 或 text：只限 stdout、stderr、file
  add_source: true
  service: order-service      # 加上 service 欄位
  fields: {env: prod}         # 每筆紀錄都帶的固定欄位
  outputs:                    # 沒寫時預設 stdout
    stdout: {}
    file: {path: /var/log/app/app.log, max_size: 100MiB, max_backups: 7, max_age: 72h, compress: true}
    errors: {type: file, path: /var/log/app/error.log, level: error}
    gelf: {addr: "graylog:12201"}
    syslog: {network: udp, addr: "10.0.0.5:514"}
    elasticsearch: {addresses: ["https://es:9200"], index: "logs-{service}-{date:2006.01.02}"}
```

```go
import (
	"github.com/linzeyan/loadconf/connector/conn_gorm_log"
	"github.com/linzeyan/loadconf/logger/sink_otlp"
)

// OTLP 因為 gRPC 依賴較重，放在獨立的 module，要自己傳進去。
log, err := logger.New(ctx, cfg.Log,
	logger.WithSink("otlp", sink_otlp.Open),
	logger.WithContextAttrs(sink_otlp.TraceAttrs)) // 從 ctx 加上 trace_id、span_id
log.InfoContext(ctx, "handled")

// driver 要用預設以外的 logger，就傳 WithLogger。gorm 的等級也可以寫在設定檔：
type Config struct {
	GormLog conn_gorm_log.Config // slow_threshold、level、parameterized_queries
}
gdb, err := conn_gorm.OpenMySQL(ctx, cfg.MySQL.MustGet("main"),
	conn_gorm.WithGormConfig(&gorm.Config{Logger: conn_gorm_log.New(nil, cfg.GormLog)}))
es, err := conn_es8.Open(ctx, cfg.Elasticsearch, conn_es8.WithLogger(auditLog))

// 這些 driver 只有整個 process 共用的 logger，要自己設定一次。
redis.SetLogger(conn_redis.SlogLogger(log.Logger, slog.LevelWarn))
sarama.Logger = conn_kafka_sarama.SlogLogger(log.Logger, slog.LevelInfo)
mssql.SetContextLogger(conn_mssql.SlogLogger(log.Logger))
restore := conn_mqtt.SetLogger(log.Logger)
```

## 版本

```bash
# 所有 module 用同一個版本號發佈，升級時一起升。
go get github.com/linzeyan/loadconf/config@v0.3.0 github.com/linzeyan/loadconf/connector/conn_gorm@v0.3.0
# 混用不同版本也能編譯，但 Go 會替共用的 module（例如 config）選用所有 module
# 要求的最高版本，所以釘在舊版並不會生效。
```

開發、測試與發版見 [CONTRIBUTING.md](CONTRIBUTING.md)。

## 贊助

贊助完全自願，不會解鎖任何功能。除了 Ko-fi，也可以用 [USDT 或 BTC](https://linzeyan.github.io/zh-tw/support/)。

<a href="https://ko-fi.com/C7A32D2NFU"><img height="36" src="https://storage.ko-fi.com/cdn/kofi6.png?v=6" alt="Buy Me a Coffee at ko-fi.com"></a>
