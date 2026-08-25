# Real-Time Banking Risk Monitoring & Promotions with Flink SQL, Tableflow, and DuckDB

# 1. Workshop Overview

In this hands-on workshop you will build a complete real-time banking analytics pipeline using Flink SQL on Confluent Cloud. Starting from synthetic card and ATM transactions, you will design streaming tables, detect risky customer behavior (large withdrawals, FX exposure, merchant failures), and enrich events with customer 360 and city/merchant discount campaigns.

![Screenshot 1](images/image1.png)

By the end of the core phases, you will have implemented end-to-end risk monitoring and promotional use cases fully in Flink SQL. In the optional advanced phases, you will persist Flink outputs into Iceberg tables via Tableflow, analyze them with DuckDB, and (optionally) generate AI-based risk summaries using AWS Bedrock.

## 1.1. Scenario

You are a **Solutions/Data Engineer** at a **retail bank**. The bank wants to:

- Monitor **card/ATM transactions** in real time.

- Detect **risky customer behavior**:

    - Large / frequent **cash withdrawals**.
    - High **FX exposure** for foreign-currency transactions.
    - **Merchants** experiencing repeated **failed payments**.

- Enrich transactions with:

    - **Customer profiles** (Customer 360).
    - **City + merchant discount campaigns**.

- (Advanced) Make this data available to:

    - **Tableflow** (as Iceberg tables).
    - **DuckDB** (for analytics).

All streaming data is created with the **Flink `faker` connector**, so you can run the full workshop **inside Confluent Cloud Flink SQL** without any external sources.

![Screenshot 2](images/image2.png)

## 1.2. Learning Path

You will go through 4 phases:

1. **Phase 1 – Streaming Data with Faker (Flink SQL)**

    Build streaming tables:

    - `card_transactions`
    - `retail_customers`
    - `city_discounts`

2. **Phase 2 – Risk Detection (Flink SQL)**

    - Global KPI (GROUP BY).
    - Rolling 1-hour risk (window `OVER`).
    - Persisted risk table (`flagged_transactions`).
    - Alert tables (`fx_risk_alerts`, `withdrawal_risk_alerts`).
    - Merchant failure KPI (TUMBLE).

3. **Phase 3 – Enrichment & Patterns (Flink SQL)**

    - Apply discounts (interval join) → `discounted_transactions`.
    - Customer 360 (temporal join) → `card_transactions_with_customer`.
    - Failure pattern detection (`MATCH_RECOGNIZE`) → `merchant_failure_patterns`.

4. **Phase 4 – Flink → Tableflow → DuckDB**

    - Enable Tableflow → Iceberg tables.
    - Query with DuckDB.

## 1.3. Prerequisites

**Required for Phases 1–3:**

- You have registered a **Confluent Cloud** account (trial or paid) at https://confluent.cloud.

- You have created a **Basic Kafka cluster** in Confluent Cloud (AWS) in your chosen **region Jakarta**.

- You have created a **Flink compute pool** in **the same cloud and region** as the Basic Kafka cluster.

- You have a **Flink SQL workspace** attached to that compute pool.

- Access to a **Confluent Cloud Flink SQL** workspace.

### 1.3.1. Register to Confluent Cloud

**Steps:**

1. Go to https://confluent.cloud in your browser:

2. Click on the “Sign up and try it for free” button below the “Forgot password” button:

    ![Screenshot 3a](images/image3a.png)

3. Fill all the fields and click on the “Sign up with email” button:

    ![Screenshot 3b](images/image3b.png)

    After you clicked the “Sign up with email” button, you should see this message:

    ![Screenshot 3c](images/image3c.png)

4. Login to your email.

5. Open the verification email from Confluent Cloud:

    ![Screenshot 4](images/image4.png)

6. Click the “Verify email address” button:

---

### 1.3.2. Create a Confluent Cloud Environment

**Steps to create an environment:**

1. On the Confluent Cloud home screen, click "Environments" in the left-hand menu:

    ![Screenshot 5](images/image5.png)

2. Click the "Add cloud environment" button on the right side of the page:

    ![Screenshot 6](images/image6.png)

3. Create an environment with the following specifications:

    a. Environment name: demo_environment

    b. Stream Governance package: Essentials

    ![Screenshot 7](images/image7.png)

4. Click "Create" to finish setting up your environment.

---

### 1.3.3. Create a Basic Kafka cluster

After you created an environment, the menu should change to the “Create cluster” menu.

**Steps to create a Basic cluster:**

1. Create a Kafka cluster with the following specifications:

    a. Cluster name: dswt_basic_cluster

    b. Cluster type: Basic

    c. Cloud provider: AWS

    d. Region: Singapore (ap-southeast-1)

    ![Screenshot 8](images/image8.png)


2. Click the "Launch cluster" button to create your cluster.

---

### 1.3.4. Create a Flink Compute Pool

**Steps to create a Flink Compute Pool:**

1. In the left-hand menu, select "Flink":

    ![Screenshot 9](images/image9.png)

2. Click the "Compute pools" tab:

    ![Screenshot 10](images/image10.png)

3. Click the "Add compute pool" button on the right side of the page:

    ![Screenshot 11](images/image11.png)

4. Choose your preferred cloud provider. For this workshop, we'll use "AWS", and for the region, we'll choose **Singapore**. Please note that the Flink compute pool must match the Kafka cluster's region:

    ![Screenshot 12](images/image12.png)

5. Enter a name for your compute pool. For this workshop, we’ll use "**dswt_flink_compute_pool**", then **update the “Max size” to 20 CFU**:

    ![Screenshot 13](images/image13.png)

6. Click the "Create" button to create your compute pool.

---

### 1.3.5. Open the Flink SQL Workspace

**Steps to Open a SQL Workspace:**

1. Click the "Open SQL workspace" button on the right side of the page:

    ![Screenshot 14](images/image14.png)

2. Open the "Catalog" dropdown in the top-right corner and select "demo_environment" to access your previously provisioned environment:

    ![Screenshot 15](images/image15.png)

3. Open the "Database" dropdown in the top right corner and choose "dswt_basic_cluster" to access your previously provisioned Kafka cluster:

    ![Screenshot 16](images/image16.png)
---

# 2. Phase 1 – Streaming Data with Faker (Flink SQL)

**Goal:** Create 3 core streaming tables using **`connector = 'faker'`**:

- `card_transactions`

- `retail_customers`

- `city_discounts`

All SQL in this phase is run in the **Flink SQL workspace**.

---

## 2.1. Step 1 – Card Transactions (`card_transactions`)

### 2.1.1. Objective

Create a **continuous stream of card/ATM transactions** to be used as the main fact table for risk and promotions.

### 2.1.2. Create faker source table: `card_transactions_raw`

```
CREATE TABLE card_transactions_raw (
    txn_id STRING NOT NULL,
    account_number STRING,
    `timestamp` TIMESTAMP(3) WITH LOCAL TIME ZONE,
    amount DECIMAL(10, 2),
    currency STRING,
    merchant STRING,
    location STRING,
    status STRING,
    transaction_type STRING,
    CONSTRAINT PK_card_txn PRIMARY KEY (txn_id) NOT ENFORCED
) DISTRIBUTED BY HASH(txn_id) INTO 6 BUCKETS WITH (
    'connector' = 'faker',
    'changelog.mode' = 'append',
    'fields.account_number.expression' = 'ACC#{Number.numberBetween ''1000000'',''1005000''}',
    'fields.amount.expression' = '#{NUMBER.numberBetween ''10'',''1000''}',  'fields.currency.expression' = '#{Options.option ''USD'',''EUR'',''INR'',''GBP'',''JPY''}',
    'fields.location.expression' = '#{Options.option ''New York'',''Los Angeles'',''Chicago'',''Charlotte '',''San Francisco'',''Indianapolis'',''Seattle'',''Denver'',''Washington'',''Boston'',''El Paso'',''Nashville'',''Detroit'',''Oklahoma City'',''Portland'',''Las Vegas'',''Memphis'',''Louisville'',''Baltimore''}',
    'fields.merchant.expression' = '#{Options.option ''Walmart Inc.'', ''Amazon.com Inc.'', ''CVS Health'', ''Costco Wholesale Corporation'', ''Schwarz Group'', ''McKesson Corporation'', ''McDonalds Corporation'', ''Starbucks Corporation'', ''Cencora'', ''The Home Depot Inc.'', ''Yum! Brands'', ''The Kroger Co.'', ''Aldi Group'', ''Walgreens Boots Alliance'', ''Cardinal Health'', ''Subway'', ''JD.com Inc.'', ''Target Corporation'', ''Ahold Delhaize'', ''Lowe Companies Inc.''}',
    'fields.transaction_type.expression' = '#{Options.option ''payment'',''payment'', ''payment'' ,''refund'', ''withdrawal''}',
    'fields.status.expression' = '#{Options.option ''Successful'',''Successful'', ''Failed'' }',
    'fields.txn_id.expression' = '#{IdNumber.valid}',
    'rows-per-second' = '20'
);
```

**Function explanations**

- `connector = 'faker'`: generates synthetic rows continuously.

- `changelog.mode = 'append'`: every generated row is an **insert**, no updates.
- `DISTRIBUTED BY HASH(txn_id)`: spreads rows across buckets by transaction ID (parallelism).

- `CONSTRAINT PK_card_txn PRIMARY KEY NOT ENFORCED`:

    - Declares a logical PK, but Flink does **not enforce uniqueness**.

**Check data**

```
SELECT * FROM card_transactions_raw LIMIT 5;
```

**Example 5 rows (card_transactions_raw)**

| txn_id | account_number | timestamp | amount | currency | merchant | location | status | transaction_type |
| :--- | --- | --- | --- | :--- | :--- | --- | --- | :--- |
| TXN-001 | ACC1000123 | 2024-01-01  10:00:10 | 250.00 | USD | Walmart Inc. | New York | Successful | payment |
| TXN-002 | ACC1000456 | 2024-01-01  10:00:15 | 80.00 | USD | Walmart Inc. | New York | Failed | payment |
| TXN-003 | ACC1000123 | 2024-01-01  10:01:30 | 500.00 | EUR | Amazon.com Inc. | Seattle | Successful | withdrawal |
| TXN-004 | ACC1000456 | 2024-01-01  10:02:45 | 120.00 | GBP | Starbucks Corp. | Boston | Successful | payment |
| TXN-005 | ACC1000789 | 2024-01-01  10:03:10 | 900.00 | USD | Costco Whole. | Denver | Successful | withdrawal |

### 2.1.3. Create logical table with watermark: `card_transactions`

```
CREATE TABLE card_transactions (
    txn_id STRING NOT NULL,
    account_number STRING,
    `timestamp` TIMESTAMP(3) WITH LOCAL TIME ZONE,
    amount DECIMAL(10, 2),
    currency STRING,
    merchant STRING,
    location STRING,
    status STRING,
    transaction_type STRING,
    WATERMARK FOR timestamp AS timestamp - INTERVAL '5' SECOND,
    PRIMARY KEY (txn_id) NOT ENFORCED
) 
WITH ('changelog.mode' = 'append')
AS
SELECT * FROM card_transactions_raw;
```

**Function explanations**

- `WATERMARK FOR timestamp AS timestamp - INTERVAL '5' SECOND`:
    - Tells Flink how far **behind** it can consider event time to be “on time”.
    - Used for **event-time windows** like `TUMBLE` and `HOP`.

- `PRIMARY KEY (txn_id) NOT ENFORCED`:

    - Logical PK; helps with **upsert** sinks or queries but not enforced for uniqueness.
    
**Why this step**

- You separate **physical ingestion** (faker) from a **clean logical view** with event-time semantics.

- All further queries will use **`card_transactions`**.

---

## 2.2. Step 2 – Retail Customers (`retail_customers`)

### 2.2.1. Objective

Create a stream of **customer master data** and a versioned table suitable for **temporal joins**.

2.2.2. Create faker source: `retail_customers_raw`

```
CREATE TABLE retail_customers_raw (
    account_number STRING NOT NULL,
    customer_name STRING,
    email STRING,
    phone_number STRING,
    date_of_birth TIMESTAMP(3),
    city STRING,
    created_at TIMESTAMP(3) WITH LOCAL TIME ZONE
)
DISTRIBUTED INTO 6 BUCKETS
WITH (
    'connector' = 'faker',
    'changelog.mode' = 'append',
    'fields.account_number.expression' = 'ACC#{Number.numberBetween ''1000000'',''1005000''}',
    'fields.customer_name.expression' = '#{Name.fullName}',
    'fields.email.expression' = '#{Internet.emailAddress}',
    'fields.phone_number.expression' = '#{PhoneNumber.cellPhone}',
    'fields.date_of_birth.expression' = '#{date.birthday ''18'',''50''}',
    'fields.city.expression' = '#{Address.city}',
    'rows-per-second' = '5'
);
```

**Check**

```
SELECT * FROM retail_customers_raw LIMIT 5;
```

**Example 5 rows**

| account_number | customer_name | email | phone_number | date_of_birth | city | created_at |
| :--- | --- | :--- | :--- | :--- | :--- | :---: |
| ACC1000123 | Alice Johnson | alice.j@example.com | +1-555-111-1111 | 1990-05-10 00:00:00 | New York | 2024-01-01 09:55:00 |
| ACC1000456 | Bob Smith | bob.smith@example.com | +1-555-222-2222 | 1985-02-20 00:00:00 | Seattle | 2024-01-01 09:58:00 |
| ACC1000789 | Carol Martinez | carol.m@example.com | +1-555-333-3333 | 1992-07-15 00:00:00 | Boston | 2024-01-01 10:00:00 |
| ACC1000456 | Bob A. Smith | bob.a.smith@example.com | +1-555-222-3333 | 1985-02-20 00:00:00 | Seattle | 2024-01-01 10:05:00 |
| ACC1000999 | Daniel Lee | daniel.lee@example.com | +1-555-444-4444 | 1988-11-30 00:00:00 | Chicago | 2024-01-01 10:07:00 |

---

### 2.2.3. Create versioned table: `retail_customers`

```
CREATE TABLE retail_customers (
    account_number STRING NOT NULL,
    customer_name STRING,
    email STRING,
    phone_number STRING,
    date_of_birth TIMESTAMP(3),
    city STRING,
    created_at TIMESTAMP(3) WITH LOCAL TIME ZONE,
    WATERMARK FOR created_at AS created_at - INTERVAL '5' SECONDS,
    PRIMARY KEY (account_number) NOT ENFORCED
)
WITH ('changelog.mode' = 'upsert')
AS
SELECT * FROM retail_customers_raw;
```

**Function explanations**

- `changelog.mode = 'upsert'`:

    - Flink will treat rows as **updates keyed by `account_number`**.

    - Only the latest row per key is kept in the table state.

- This makes `retail_customers` behave like a **slowly changing dimension**. 

**Example: updates for ACC1000456**

Source (`retail_customers_raw`):

| account_number | customer_name | email | created_at |
| :--- | :--- | :--- | --- |
| ACC1000456 | Bob Smith | bob.smith@example.com | 2024-01-01 09:58:00 |
| ACC1000456 | Bob A. Smith | bob.a.smith@example.com | 2024-01-01 10:05:00 |

`retail_customers` now holds only:

| account_number | customer_name | email | created_at |
| :--- | :--- | :--- | --- |
| ACC1000456 | Bob A. Smith | bob.a.smith@example.com | 2024-01-01 10:05:00 |

---

## 2.3. Step 3 – City/Merchant Discounts (`city_discounts`)

### 2.3.1. Objective

Simulate **discount campaigns** for specific cities and merchants.

### 2.3.2. Create faker source: `city_discounts_raw`

```
CREATE TABLE city_discounts_raw (
    city STRING,
    merchant_name STRING,
    min_transaction_value DECIMAL(10, 2),
    discount_amount DECIMAL(10, 2),
    `timestamp` TIMESTAMP(3) WITH LOCAL TIME ZONE
)
DISTRIBUTED INTO 6 BUCKETS
WITH (
    'connector' = 'faker',
    'changelog.mode' = 'append',
    'fields.city.expression' = '#{Options.option ''New York'',''Los Angeles'',''Chicago'',''Charlotte '',''San Francisco'',''Indianapolis'',''Seattle'',''Denver'',''Washington'',''Boston'',''El Paso'',''Nashville'',''Detroit'',''Oklahoma City'',''Portland'',''Las Vegas'',''Memphis'',''Louisville'',''Baltimore''}',
    'fields.merchant_name.expression' = '#{Options.option ''Walmart Inc.'', ''Amazon.com Inc.'', ''CVS Health'', ''Costco Wholesale Corporation'', ''Schwarz Group'', ''McKesson Corporation'', ''McDonalds Corporation'', ''Starbucks Corporation'', ''Cencora'', ''The Home Depot Inc.'', ''Yum! Brands'', ''The Kroger Co.'', ''Aldi Group'', ''Walgreens Boots Alliance'', ''Cardinal Health'', ''Subway'', ''JD.com Inc.'', ''Target Corporation'', ''Ahold Delhaize'', ''Lowe Companies Inc.''}',
    'fields.min_transaction_value.expression' = '#{NUMBER.numberBetween ''500'',''1000''}',
    'fields.discount_amount.expression' = '#{NUMBER.numberBetween ''2'',''20''}',
    'rows-per-second' = '5'
);
```

Check:

```
SELECT * FROM city_discounts_raw LIMIT 5;
```

**Example 5 rows**

| city | merchant_name | min_transaction_value | discount_amount | timestamp |
| :--- | --- | :--- | :--- | :--- |
| New York | Walmart Inc. | 750.00 | 10.00 | 2024-01-01 10:00:00 |
| New York | Walmart Inc. | 900.00 | 15.00 | 2024-01-01 10:30:00 |
| Seattle | Amazon.com Inc. | 600.00 | 5.00 | 2024-01-01 10:05:00 |
| Boston | Starbucks Corp. | 400.00 | 8.00 | 2024-01-01 10:10:00 |
| Denver | Costco Whole. | 850.00 | 12.00 | 2024-01-01 10:20:00 |

---

### 2.3.3. Create logical discounts table: `city_discounts`

```sql
CREATE TABLE city_discounts (
    city STRING,
    merchant_name STRING,
    min_transaction_value DECIMAL(10, 2),
    discount_amount DECIMAL(10, 2),
    `timestamp` TIMESTAMP(3) WITH LOCAL TIME ZONE,
    WATERMARK FOR timestamp AS timestamp - INTERVAL '5' SECONDS   
)
WITH ('changelog.mode' = 'append')
AS
SELECT * FROM city_discounts_raw;
```

**Function explanation**

- Watermark lets us do **interval joins** based on event time (e.g. discounts active at/around a transaction time).

---

# 3. Phase 2 – Risk Detection (Flink SQL)

**Goal:** Implement effective **risk monitoring** for withdrawals and FX exposure, and generate alerts/KPIs.

You will:

1. Global KPI (GROUP BY).

2. Rolling 1-hour withdrawal risk.

3. Rolling FX exposure.

4. Persist `flagged_transactions`.

5. Route alerts.

6. Compute merchant failure KPIs.

---

## 3.1. Step 4 – Global Withdrawal KPI (GROUP BY)

```
SELECT
    account_number,
    transaction_type,
    SUM(amount) AS total_withdrawn
FROM card_transactions
WHERE transaction_type = 'withdrawal' AND status = 'Successful'
GROUP BY account_number, transaction_type
HAVING SUM(amount) > 5000;
```

**Function explanations**

- `GROUP BY`: groups rows by `account_number` and `transaction_type`.
- `SUM(amount)`: sums the `amount` within each group.

- `HAVING`: filters **grouped results** (like WHERE for aggregated rows).

**Example input (withdrawals)**

| txn_id | account_number | timestamp | amount | status | transaction_type |
| :--- | --- | :--- | :--- | :--- | :--- |
| W1 | ACC1000123 | 10:00 | 2000 | Successful | withdrawal |
| W2 | ACC1000123 | 10:20 | 4000 | Successful | withdrawal |
| W3 | ACC1000123 | 10:40 | 1000 | Failed | withdrawal |
| W4 | ACC1000456 | 10:05 | 1500 | Successful | withdrawal |
| W5 | ACC1000456 | 10:35 | 4500 | Successful | withdrawal |

**Example output**

| account_number | transaction_type | total_withdrawn |
| :--- | :--- | :--- |
| ACC1000123 | withdrawal | 6000.00 |
| ACC1000456 | withdrawal | 6000.00 |

**Why this query**

- Gives a **global, lifetime KPI** per account.

- It does **not** consider **time windows**; for streaming alerts we need rolling windows (next step).

---

## 3.2. Step 5 – Rolling Withdrawal Risk (OVER Window)

```
SELECT
    txn_id,
    account_number,
    currency,
    transaction_type,
    amount,
    merchant,
    location,
    SUM(amount) OVER w AS total_withdrawal_last_hour,
    CASE WHEN SUM(amount) OVER w > 10000 
        THEN 'YES'
        ELSE 'NO'
    END AS WITHDRAW_FLAG
FROM card_transactions
WHERE transaction_type = 'withdrawal' AND status = 'Successful'
WINDOW w AS (
    PARTITION BY account_number, transaction_type
    ORDER BY timestamp ASC
    RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW
);
```

**Function explanations**

- `SUM(amount) OVER w`:

    - A **window function** that computes a sum across a set of rows defined by window `w`.

- `WINDOW w AS (...)`:

    - `PARTITION BY account_number, transaction_type`:

        - Keeps independent windows per account & type.

    - `ORDER BY timestamp ASC`:

        - Processes events in time order.

    - `RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW`:
        - The window covers events in the last 1 hour up to the current event.

**Example input (ACC1000123)**

| txn_id | timestamp | amount | status | transaction_type |
| :--- | :--- | :--- | :--- | :--- |
| W1 | 10:00:00 | 4000 | Successful | withdrawal |
| W2 | 10:20:00 | 3000 | Successful | withdrawal |
| W3 | 10:40:00 | 5000 | Successful | withdrawal |
| W4 | 11:30:00 | 2000 | Successful | withdrawal |
| W5 | 12:00:00 | 1000 | Successful | withdrawal |

**Example output**

| txn_id | timestamp | amount | total_withdrawal_last_hour | WITHDRAW_FLAG (limit 10k) |
| :--- | :--- | :--- | :--- | :--- |
| W1 | 10:00 | 4000 | 4000 | NO |
| W2 | 10:20 | 3000 | 7000 (W1+W2) | NO |
| W3 | 10:40 | 5000 | 12000 (W1+W2+W3) | YES |
| W4 | 11:30 | 2000 | 2000 | NO |
| W5 | 12:00 | 1000 | 3000 (W4+W5) | NO |

**Why this query**

- Computes a **time-bounded risk metric** for each event.

- Different from GROUP BY: you get a **row per transaction** with a rolling sum, suitable for **real-time alerts**.

---

## 3.3. Step 6 – Rolling FX Exposure

```
WITH fx_exposure AS (
    SELECT
        txn_id,
        account_number,
        currency,
        amount,
        SUM(amount) OVER w AS total_fx_amount,
        CASE WHEN SUM(amount) OVER w > 3000
            THEN 'YES'
            ELSE 'NO'
        END AS FX_FLAG
    FROM card_transactions
    WHERE transaction_type <> 'refund' AND status = 'Successful'
    WINDOW w AS (
        PARTITION BY account_number, currency
        ORDER BY timestamp ASC
        RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW
    )
)
SELECT * FROM fx_exposure;
```

**Function explanations**
- Same window function pattern as Step 5, but:

    - `PARTITION BY account_number, currency`:

        - Windows per account and per currency.

    - Excludes `refund` so we only measure exposure from outgoing spend.

**Example input (ACC1000456, EUR)**

| txn_id | timestamp | amount | currency | transaction_ type | status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| F1 | 10:10 | 1500 | EUR | payment | Successful |
| F2 | 10:30 | 1000 | EUR | payment | Successful |
| F3 | 10:40 | 800 | EUR | payment | Successful |
| F4 | 11:15 | 2000 | EUR | payment | Successful |
| F5 | 11:40 | 1000 | EUR | refund | Successful |

**Example output (FX limit 3000)**

| txn_id | amount | total_fx_amount | FX_FLAG |
| :--- | :--- | :--- | :--- |
| F1 | 1500 | 1500 | NO |
| F2 | 1000 | 2500 | NO |
| F3 | 800 | 3300 | YES |
| F4 | 2000 | 2000 | NO |
| F5 | 1000 | – (excluded) | – |

**Why this query**

- Adds additional risk dimension: **per-currency FX exposure** within a moving window.

---

## 3.4. Step 7 – Persist Risks in `flagged_transactions`
### 3.4.1. Create table

```
CREATE TABLE flagged_transactions (
    txn_id STRING,
    account_number STRING,
    currency STRING,
    transaction_type STRING,
    amount DECIMAL(10, 2),
    merchant STRING,
    location STRING,
    `timestamp` TIMESTAMP(3) WITH LOCAL TIME ZONE,  withdrawal_total DECIMAL(10, 2),
    withdraw_flag STRING,
    forex_total DECIMAL(10, 2),
    fx_flag STRING,
    PRIMARY KEY (txn_id) NOT ENFORCED
);
```

### 3.4.2. Insert from rolling queries

```
INSERT INTO flagged_transactions
WITH flagged_withdrawal_tx AS (
    SELECT
        txn_id,
        account_number,
        currency,
        transaction_type,
        amount,
        merchant,
        location,
        `timestamp`,
        SUM(amount) OVER w AS total_withdrawal,
        CASE WHEN SUM(amount) OVER w > 5000
            THEN 'YES'
            ELSE 'NO'
        END AS WITHDRAW_FLAG
    FROM card_transactions
    WHERE transaction_type = 'withdrawal' AND status = 'Successful'
    WINDOW w AS (
        PARTITION BY account_number, transaction_type
        ORDER BY timestamp ASC
        RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW
    )
),
flagged_currency_tx AS (
    SELECT
        txn_id,
        account_number,
        currency,
        SUM(amount) OVER w AS total_fx,
        CASE WHEN SUM(amount) OVER w > 3000
            THEN 'YES'
            ELSE 'NO'
        END AS FX_FLAG
    FROM card_transactions
    WHERE transaction_type <> 'refund' AND status = 'Successful'
    WINDOW w AS (
        PARTITION BY account_number, currency
        ORDER BY timestamp ASC
        RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW
    )
)
SELECT
    A.txn_id,
    A.account_number,
    A.currency,
    A.transaction_type,
    A.amount,
    A.merchant,
    A.location,
    A.`timestamp`,
    B.total_withdrawal AS withdrawal_total,
    COALESCE(B.WITHDRAW_FLAG, 'NO') AS withdraw_flag,
    C.total_fx AS forex_total,
    C.FX_FLAG AS fx_flag
FROM card_transactions A
LEFT JOIN flagged_withdrawal_tx B ON A.txn_id = B.txn_id AND A.account_number = B.account_number
LEFT JOIN flagged_currency_tx C ON A.txn_id = C.txn_id AND A.account_number = C.account_number
WHERE COALESCE(B.WITHDRAW_FLAG, 'NO') = 'YES' OR C.FX_FLAG = 'YES';
```

Full SQL already shown above; here’s the concept:

- Two CTEs:

    - `flagged_withdrawal_tx` – rolling withdrawal totals + flags.

    - `flagged_currency_tx` – rolling FX totals + flags.

- Join them back to `card_transactions`.

- Filter to rows where at least one of the flags is `YES`.

**Example input combination**

(From previous steps, assuming these rows had flags)

| txn_id | account_number | amount | currency | withdrawal_total | WITHDRAW_FLAG | total_fx | FX_FLAG |
| :--- | --- | :--- | --- | --- | :--- | :--- | --- |
| W2 | ACC1000123 | 3000 | USD | 7000 | YES | NULL | NULL |
| W3 | ACC1000123 | 5000 | USD | 12000 | YES | NULL | NULL |
| F3 | ACC1000456 | 800 | EUR | NULL | NO | 3300 | YES |
| F4 | ACC1000456 | 2000 | EUR | NULL | NO | 2000 | NO |
| P1 | ACC1000789 | 100 | USD | NULL | NO | 100 | NO |

**Example output (`flagged_transactions`)**

| txn_id | account_number | amount | currency | withdrawal_total | withdraw_flag | forex_total | fx_flag |
| :--- | --- | :--- | --- | --- | --- | :--- | :--- |
| W2 | ACC1000123 | 3000 | USD | 7000 | YES | NULL | NULL |
| W3 | ACC1000123 | 5000 | USD | 12000 | YES | NULL | NULL |
| F3 | ACC1000456 | 800 | EUR | NULL | NO | 3300 | YES |

**Why this step**

- Gives a **single “risk fact” table** where all risky events are centralized.

## 3.5. Step 8 – Alert Routing (Statement Set)

```
CREATE TABLE fx_risk_alerts (
    txn_id STRING,
    account_id STRING,
    message STRING,
    PRIMARY KEY (txn_id) NOT ENFORCED
);
```

```
CREATE TABLE withdrawal_risk_alerts (
    txn_id STRING,
    account_id STRING,
    message STRING,
    PRIMARY KEY (txn_id) NOT ENFORCED
);
```

```sql
EXECUTE STATEMENT SET
BEGIN
    INSERT INTO fx_risk_alerts
    SELECT
        txn_id,
        account_number,
        CONCAT(
        'Dear customer ', account_number,
        ', your foreign currency transactions have exceeded the configured threshold. ',
        'Current total: ', CAST(forex_total AS STRING), ' ', currency, '.') AS message
    FROM flagged_transactions
    WHERE fx_flag = 'YES';

    INSERT INTO withdrawal_risk_alerts
    SELECT
        txn_id,
        account_number,
        CONCAT(
        'Dear customer ', account_number,
        ', your cash withdrawals have exceeded the configured threshold in the past hour. ',
        'Current total: ', CAST(withdrawal_total AS STRING), '.') AS message
    FROM flagged_transactions
    WHERE withdraw_flag = 'YES';
END;
```

**Function explanations**

- `EXECUTE STATEMENT SET ... BEGIN ... END`:

    - Runs multiple `INSERT` statements as **one Flink job**.

    - Shared sources; Flink optimizes processing of multiple sinks.

**Example outputs**

`withdrawal_risk_alerts`:

| txn_id | account_id | message (shortened) |
| :--- | :--- | :--- |
| W2 | ACC1000123 | Dear customer ACC1000123, your cash withdrawals have exceeded… (7000). |
| W3 | ACC1000123 | Dear customer ACC1000123, your cash withdrawals have exceeded… (12000). |
| Z1 | ACC1000888 | Dear customer ACC1000888, your cash withdrawals have exceeded… (9000). |

`fx_risk_alerts`:

| txn_id | account_id | message (shortened) |
| :--- | :--- | :--- |
| F3 | ACC1000456 | Dear customer ACC1000456, your foreign currency  transactions have… (3300) |
| Z1 | ACC1000888 | Dear customer ACC1000888, your foreign currency  transactions have… (5000) |

---

## 3.6. Step 9 – Merchant Failure KPI (TUMBLE)

```
SELECT
    window_start,
    window_end,
    window_time,
    merchant,
    transaction_type,
    COUNT(*) AS total_tx_failed,
    SUM(amount) AS total_amt_failed
FROM TUMBLE(
    TABLE card_transactions,
    DESCRIPTOR(timestamp),
    INTERVAL '10' MINUTES
    )
WHERE transaction_type = 'payment' AND status = 'Failed'
GROUP BY
    window_start,
    window_end,
    window_time,
    merchant,
    transaction_type;
```

**Function explanations**

- `TUMBLE(TABLE t, DESCRIPTOR(column), INTERVAL ...)`:

    - Creates **fixed, non-overlapping** time windows.

    - `window_start`, `window_end`, `window_time` are generated window columns.
- Window size: **10 minutes**.

**Example input**

| txn_id | timestamp | merchant | amount | transaction_type | status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| P1 | 10:01 | Walmart Inc. | 100 | payment | Failed |
| P2 | 10:02 | Walmart Inc. | 200 | payment | Failed |
| P3 | 10:04 | Walmart Inc. | 300 | payment | Successful |
| P4 | 10:05 | Amazon.com Inc. | 50 | payment | Failed |
| P5 | 10:11 | Walmart Inc. | 400 | payment | Failed |

**Example output**

| window_start | window_end | merchant | transaction_type | total_tx_failed | total_amt_failed |
| :--- | --- | :--- | :--- | :--- | :--- |
| 10:00 | 10:10 | Walmart Inc. | payment | 2 | 300 |
| 10:00 | 10:10 | Amazon.com Inc. | payment | 1 | 50 |
| 10:10 | 10:20 | Walmart Inc. | payment | 1 | 400 |

---

# 4. Phase 3 – Enrichment & Patterns

**Goal:** Add value via **discount application**, **Customer 360**, and **pattern detection**. You build:
- `discounted_transactions`

- `card_transactions_with_customer`

- `merchant_failure_patterns`

## 4.0. Step 1 – Create a New Workspace

### 4.0.1. Create a new Workspace

Before we run out of cells in our current workspace, we can create a new workspace and run our query for the next section there.

Click the “+” button next to our current workspace:

![Screenshot 17](images/image17.png)

Choose your current environment (in our case, the environment is called “demo_environment”), then click the “Create new workspace” button:

![Screenshot 18](images/image18.png)

---

## 4.1. Step 10 – Discounted Transactions (Interval Join)
### 4.1.1. Create table

```
CREATE TABLE discounted_transactions (
    txn_id STRING,
    account_number STRING,
    original_amount DECIMAL(10, 2),
    final_amount DECIMAL(10, 2),
    currency STRING,
    merchant STRING,
    city STRING,
    discount_amount DECIMAL(10, 2),
    discount_source STRING,
    `timestamp` TIMESTAMP(3) WITH LOCAL TIME ZONE,
    PRIMARY KEY (txn_id) NOT ENFORCED
);
```

### 4.1.2. Insert via interval join

```
INSERT INTO discounted_transactions
SELECT
    trx.txn_id,
    trx.account_number,
    trx.amount AS original_amount,
    CASE WHEN trx.amount >= disc.min_transaction_value
        THEN trx.amount - disc.discount_amount
        ELSE trx.amount
    END AS final_amount,
    trx.currency,
    trx.merchant,
    trx.location AS city,
    disc.discount_amount,
    'CITY_CAMPAIGN' AS discount_source,
    trx.`timestamp`
FROM card_transactions AS trx
LEFT JOIN city_discounts AS disc ON trx.location = disc.city
WHERE trx.timestamp BETWEEN disc.timestamp - INTERVAL '10' MINUTE
AND disc.timestamp AND trx.transaction_type <> 'refund';
```

**Function explanations**
- `LEFT JOIN ... ON trx.location = disc.city`:

    - Joins transactions with discounts in the same city.

- `WHERE trx.timestamp BETWEEN disc.timestamp - 10 MINUTE AND disc.timestamp`:

    - Enforces a **temporal relationship** (discount not older than 10min).

- `CASE WHEN ... THEN ... ELSE ... END`:

    - Applies discount only if `amount >= min_transaction_value`.

**Example input**

`card_transactions`:

| txn_id | timestamp | account_number | amount | merchant | location | transaction_type | status |
| :--- | :--- | --- | :--- | --- | --- | --- | :--- |
| D1 | 10:04 | ACC1000123 | 800 | Walmart Inc. | New York | payment | Successful |
| D2 | 10:20 | ACC1000123 | 600 | Walmart Inc. | New York | payment | Successful |
| D3 | 10:35 | ACC1000456 | 500 | Amazon.com Inc. | Seattle | payment | Successful |
| D4 | 10:50 | ACC1000789 | 900 | Costco Whole. | Denver | payment | Successful |
| D5 | 10:55 | ACC1000789 | 450 | Starbucks Corp. | Boston | refund | Successful |

`city_discounts`:

| city | merchant_name | min_transaction_value | discount_amount | timestamp |
| :--- | :--- | :--- | :--- | :--- |
| New York | Walmart Inc. | 750 | 10 | 10:05 |
| New York | Walmart Inc. | 900 | 15 | 10:30 |
| Seattle | Amazon.com Inc. | 600 | 5 | 10:37 |
| Denver | Costco Whole. | 850 | 12 | 10:52 |
| Boston | Starbucks Corp. | 400 | 8 | 10:57 |

**Example output**

| txn_id | original_amount | final_amount | discount_amount | city | merchant |
| :--- | :--- | :--- | :--- | :--- | :--- |
| D1 | 800 | 790 | 10 | New York | Walmart Inc. |
| D2 | 600 | 600 | NULL | New York | Walmart Inc. |
| D3 | 500 | 500 | NULL | Seattle | Amazon.com Inc. |
| D4 | 900 | 888 | 12 | Denver | Costco  Whole. |


---

## 4.2. Step 11 – Customer 360 (`card_transactions_with_customer`)

```
SET 'sql.tables.scan.watermark-alignment.max-allowed-drift' = '0';
SET 'sql.tables.scan.idle-timeout' = '5s';

CREATE VIEW card_transactions_with_customer AS
    SELECT
        t.txn_id,
        t.account_number,
        t.`timestamp`,
        t.amount,
        t.currency,
        t.merchant,
        t.location,
        t.status,
        t.transaction_type,
        c.customer_name,
        c.city AS customer_city
    FROM card_transactions t
    LEFT JOIN retail_customers FOR SYSTEM_TIME AS OF t.timestamp AS c
    ON t.account_number = c.account_number;
```

**Function explanations**

- `FOR SYSTEM_TIME AS OF t.timestamp`:

    - Temporal join; uses the version of `retail_customers` that was valid at `t.timestamp`.

- This ensures you get **historically correct** customer data.

**Example input**

`retail_customers` for ACC1000123:

| account_number | customer_name | city | created_at |
| :--- | :--- | :--- | --- |
| ACC1000123 | Alice Johnson | Boston | 2023-01-01 00:00:00 |
| ACC1000123 | Alice J. Smith | New York | 2024-01-01 09:30:00 |
| ACC1000123 | Alice Smith | Chicago | 2024-01-01 11:00:00 |

`card_transactions`:

| txn_id | account_number | timestamp | amount | merchant | location |
| :--- | --- | :--- | :--- | :--- | :--- |
| C1 | ACC1000123 | 2024-01-01 09:45:00 | 200 | Walmart Inc. | New York |
| C2 | ACC1000123 | 2024-01-01 10:30:00 | 300 | Amazon.com Inc. | New York |
| C3 | ACC1000123 | 2024-01-01 11:15:00 | 150 | Starbucks Corp. | Chicago |

**Example output**

| txn_id | timestamp | amount | merchant | customer_name | customer_city |
| :--- | :--- | :--- | :--- | --- | :--- |
| C1 | 2024-01-01 09:45:00 | 200 | Walmart Inc. | Alice J. Smith | New York |
| C2 | 2024-01-01 10:30:00 | 300 | Amazon.com Inc. | Alice J. Smith | New York |
| C3 | 2024-01-01 11:15:00 | 150 | Starbucks Corp. | Alice Smith | Chicago |

---

## 4.3. Step 12 – Failure Pattern Detection (`MATCH_RECOGNIZE`)
### 4.3.1. Create pattern output table

```
CREATE TABLE merchant_failure_patterns (
    merchant STRING,
    location STRING,
    amount_list ARRAY<DECIMAL(10, 2)>,
    txn_list ARRAY<STRING>,
    total_failed_amount DECIMAL(10, 2),
    time_series ARRAY<TIMESTAMP(3) WITH LOCAL TIME ZONE>,
    first_failure_timestamp TIMESTAMP(3) WITH LOCAL TIME ZONE,
    last_failure_timestamp TIMESTAMP(3) WITH LOCAL TIME ZONE
);
```

### 4.3.2. Insert via `MATCH_RECOGNIZE`

```
INSERT INTO merchant_failure_patterns
SELECT
    merchant,
    location,
    amount_list,
    txn_list,
    total_transaction_value,
    time_series,
    start_tstamp,
    end_tstamp
FROM card_transactions
MATCH_RECOGNIZE (
    PARTITION BY merchant, location
    ORDER BY timestamp
    MEASURES
        ARRAY_AGG(failed_event.amount) AS amount_list,
        ARRAY_AGG(failed_event.txn_id) AS txn_list,
        SUM(failed_event.amount) AS total_transaction_value,
        ARRAY_AGG(failed_event.timestamp) AS time_series,
        FIRST(failed_event.timestamp) AS start_tstamp,
        LAST(failed_event.timestamp) AS end_tstamp
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (failed_event{3})
    DEFINE failed_event AS failed_event.status = 'Failed'
) MR;
```

**Function explanations**

- `MATCH_RECOGNIZE`:

    - Allows **pattern matching over ordered events**.

- `PARTITION BY merchant, location`:

    - Analyze each merchant/location separately.

- `PATTERN (failed_event{3,})`:

    - Look for **3 or more consecutive failed_event rows**.

- `DEFINE failed_event AS failed_event.status = 'Failed'`:

    - Defines a failed event as one whose `status = 'Failed'`.

**Example input (Walmart Inc., New York)**

| txn_id | timestamp | status | amount | merchant | location |
| :--- | :--- | :--- | :--- | :--- | :--- |
| F1 | 10:00:00 | Failed | 50 | Walmart Inc. | New York |
| F2 | 10:01:30 | Failed | 60 | Walmart Inc. | New York |
| F3 | 10:02:00 | Failed | 70 | Walmart Inc. | New York |
| F4 | 10:03:00 | Successful | 100 | Walmart Inc. | New York |
| F5 | 10:04:00 | Failed | 30 | Walmart Inc. | New York |
| F6 | 10:05:00 | Failed | 40 | Walmart Inc. | New York |
| F7 | 10:06:00 | Failed | 50 | Walmart Inc. | New York |

**Example output**

| merchant | location | amount_list | txn_list | total_failed_amount | first_failure_timestamp | last_failure_timestamp |
| --- | :--- | --- | --- | :--- | :--- | :--- |
| Walmart Inc. | New York | [50, 60, 70] | [F1,F2,F3] | 180 | 10:00:00 | 10:02:00 |
| Walmart Inc. | New York | [30, 40, 50] | [F5,F6,F7] | 120 | 10:04:00 | 10:06:00 |

---

# 5. Phase 4 – Flink → Tableflow → DuckDB (Detailed) 

**Advanced** – Requires Confluent Cloud Kafka + Tableflow and local DuckDB.

**Goal:** Make Flink outputs (**risk** and **discounts**) available as **Iceberg tables** that you can query with DuckDB.

## 5.1. Step 13.3 – Enable Tableflow in Confluent Cloud

In Confluent Cloud UI:

1. Go to your **Kafka cluster**.

2. Click **Tableflow**.

3. For topic **`flagged_transactions`**:

    - Click **Enable Tableflow**.

    - Use Confluent-managed storage.

4. For topic **`discounted_transactions`**:

    - Click **Enable Tableflow**.

5. Wait a few minutes.

Now Tableflow maintains **Iceberg tables** with the same names.

---

## 5.2. Step 13.4 – Query Tableflow with DuckDB

### 5.4.1 Install DuckDB and extensions

#### 5.4.1.1 Install DuckDB in macOS

```
curl https://install.duckdb.org | sh
echo 'export PATH="/Users/<YOUR_OS_USERNAME>/.duckdb/cli/latest":$PATH' >> ~/.zshrc
source ~/.zshrc
duckdb
```

For example:

```
curl https://install.duckdb.org | sh
echo 'export PATH="/Users/ahartono/.duckdb/cli/latest":$PATH' >> ~/.zshrc source ~/.zshrc
duckdb
```

In DuckDB:

```
INSTALL httpfs;
LOAD httpfs;

INSTALL iceberg;
LOAD iceberg;
```

#### 5.4.1.2 Install DuckDB in Windows

Open DuckDB’s installation page:

https://duckdb.org/install/?platform=windows\&environment=cli

Click the “Command line” and “Windows” option, then choose the top “Direct Downloads” option:

![Screenshot 19](images/image19.png)

Open the directory where the DuckDB zip file was downloaded: 

![Screenshot 20](images/image20.png)

Extract the DuckDB zip file:

![Screenshot 21](images/image21.png)

Move the DuckDB executable file to your preferred installation folder. In this example, the folder is located at C:\opt\DuckDB:

![Screenshot 22](images/image22.png)

Now, we will add the path to the DuckDB executable file to the Windows environment variables so that it can be accessed from anywhere in PowerShell.

Press Windows + R, then type sysdm.cpl to open the System Properties window:

![Screenshot 23](images/image23.png)

Click on the Environment Variables button:

![Screenshot 24](images/image24.png)

Click the “Path” variable (highlighted in the picture below), then click the top “Edit” button:

![Screenshot 25](images/image25.png)

Click the New button:

![Screenshot 26](images/image26.png)

Write the path where you placed the DuckDB executable file. In this example, the folder is located at “C:\opt\DuckDB”, then click the “OK” button:

![Screenshot 27](images/image27.png)

Click the “OK” button:

![Screenshot 28](images/image28.png)

Open Windows PowerShell:

![Screenshot 29](images/image29.png)

Type “duckdb” and press Enter, if you are able to see this screen, you have successfully installed DuckDB in your Windows device:

![Screenshot 30](images/image30.png)

In DuckDB:

```
INSTALL httpfs;
LOAD httpfs;

INSTALL iceberg;
LOAD iceberg;
```

### 5.2.2. Attach Tableflow catalog

1. From Confluent Cloud Tableflow UI:

    Get the **REST Catalog Endpoint**, e.g.:

        ```
        https://tableflow.ap-southeast-1.aws.confluent.cloud/iceberg/catalog/organizations/{ORG _ID}/environments/{ENV_ID}
        ```

    The Tableflow Endpoint is highlighted in the image below:

    ![Screenshot 31](images/image31.png)

    Create an **API key** (CLIENT_ID / CLIENT_SECRET).

    Click the hamburger menu in the top-right corner of the screen and then click the “API keys” menu:

    ![Screenshot 32](images/image32.png)

    Click the “Add API key” button in the top-right corner of the “API Keys” table:

    ![Screenshot 33](images/image33.png)

    Click the “My account” option, then click the “Next” button:

    ![Screenshot 34](images/image34.png)

    Click the “Tableflow” option, then click the “Next” button:

    ![Screenshot 35](images/image35.png)

    Add a name and description for the API key, then click the “Create API key” button.

    ![Screenshot 36](images/image36.png)

    Note your **Cluster ID**, e.g. `lkc-abc123`.

    The cluster ID is highlighted in the image below:

    ![Screenshot 37](images/image37.png)

2. In DuckDB:

```
CREATE SECRET iceberg_secret (
    TYPE ICEBERG,
    CLIENT_ID '<YOUR_TABLEFLOW_API_KEY>',
    CLIENT_SECRET '<YOUR_TABLEFLOW_API_SECRET>',
    ENDPOINT
    'https://tableflow.<REGION>.aws.confluent.cloud/iceberg/catalog/organizations/<ORG _ID>/environments/<ENV_ID>',
    OAUTH2_SCOPE 'catalog'
);
```

```
ATTACH 'warehouse' AS iceberg_catalog (
    TYPE iceberg,
    SECRET iceberg_secret,
    ENDPOINT 'https://tableflow.<REGION>.aws.confluent.cloud/iceberg/catalog/organizations/<ORG _ID>/environments/<ENV_ID>'
);
```

Example

```
CREATE SECRET iceberg_secret (
    TYPE ICEBERG,
    CLIENT_ID 'C43WHKQT65FVRCE3',
    CLIENT_SECRET 'cfltk1DXlRxl7bWfo/1qj6pROQBmpVzNTJmKrYFhH6CqupgKmpl0wvOWU1I0iCkw',
    ENDPOINT 'https://tableflow.ap-southeast-3.aws.confluent.cloud/iceberg/catalog/organizations/eb2976d2-949c-4e74-88ef-848321cca158/environments/env-30209w',
    OAUTH2_SCOPE 'catalog'
);
```

```
ATTACH 'warehouse' AS iceberg_catalog (
    TYPE iceberg,
    SECRET iceberg_secret,
    ENDPOINT 'https://tableflow.ap-southeast-3.aws.confluent.cloud/iceberg/catalog/organizations/eb2976d2-949c-4e74-88ef-848321cca158/environments/env-30209w'
);
```

### 5.2.3. Query the tables

```
USE iceberg_catalog."lkc-90ry25"; -- your cluster ID
SHOW TABLES;
.mode box
```

You should see:

- `"flagged_transactions"`

- `"discounted_transactions"`

Now query:

```
SELECT * EXCLUDE ("$$raw-key", "$$raw-value")
FROM iceberg_catalog."<CLUSTER ID>"."flagged_transactions"
LIMIT 20;
```

```
SELECT * EXCLUDE ("$$raw-key", "$$raw-value")
FROM iceberg_catalog."<CLUSTER ID>"."discounted_transactions"
LIMIT 20;
```

Example:

```
SELECT * EXCLUDE ("$$raw-key", "$$raw-value")
FROM iceberg_catalog."lkc-d2n0mz"."flagged_transactions"
LIMIT 5;
```

```
SELECT * EXCLUDE ("$$raw-key", "$$raw-value")
FROM iceberg_catalog."lkc-d2n0mz"."discounted_transactions"
LIMIT 5;
```

Note: to exit the box mode, type “.q” in your terminal”

**Example output**

| txn_id | account_number | currency | transaction_type | amount | merchant | location | withdrawal_total | withdraw_flag | forex_total | fx_flag |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | :---: | --- |
| W2 | ACC1000123 | USD | payment | 3000 | Walmart Inc. | New York | 7000 | YES | NULL | NULL |
| W3 | ACC1000123 | USD | payment | 5000 | Walmart Inc. | New York | 12000 | YES | NULL | NULL |
| F3 | ACC1000888 | EUR | payment | 800 | Amazon.com Inc.| Seattle | NULL | NO | 3300 | YES |
| Z1 | ACC1000888 | GBP | payment | 2500 | Target Corp. | Chicago | 9000 | YES | 5000 | YES |

![Screenshot 38](images/image38.png)

---

# 6. NEW – Step 6: Integrate Flink with AWS Bedrock (AI Risk Explanations)

**Optional Advanced Step (AI Integration)**

This step shows how to **prepare AI prompts with Flink** and integrate with **AWS Bedrock** using Confluent Cloud Kafka.

## 6.1. AI Use Case: “Explain This Customer’s Risk Profile” **Business Idea**

For each **high-risk customer**, we want an AI assistant (AWS Bedrock) to: 
- Summarize **why** the customer is risky:
    - How many suspicious withdrawals.

    - How much FX exposure.

    - Recent risk events.

- Suggest **2–3 next actions**:

    - Contact the customer.

    - Temporarily lower limits.

    - Flag for manual investigation.

Flink will:

1. Summarize risk **per account** using `flagged_transactions`.

2. Generate **LLM prompts** as plain text.

3. Write prompts to a Kafka topic `ai.bedrock.prompts`.

---

## 6.2. Prepare LLM Access (AWS Bedrock)

### 6.2.1. Getting the AWS Credentials

1. In the **AWS Console**, make sure you have:

    - `AWS_ACCESS_KEY_ID`

    - `AWS_SECRET_ACCESS_KEY`

    - `AWS_SESSION_TOKEN` (if using temporary credentials, e.g. from STS)

2. To get the AWS access key, secret key, and session token, open your AWS workshop link.

3. Scroll down, check the “I agree with the Terms and Conditions” checkbox, then click the “Join event” button:

    ![Screenshot 39](images/image39.png)

4. Click the “Get AWS CLI credentials”:

    ![Screenshot 40](images/image40.png)

5. Copy the access key, secret key, and session token:

    ![Screenshot 41](images/image41.png)

6. Set them as environment variables on the machine where you run the Confluent CLI:

    ```
    export AWS_ACCESS_KEY_ID="AxxxAxxxxZ"
    export AWS_SECRET_ACCESS_KEY="ShyxxxeP5xxxxxxxxx/Xmuj7s"
    export AWS_SESSION_TOKEN="Gxxxxxxxxxxxxx15"
    ```

### 6.2.2. Getting the LLM Model Endpoint

1. In the AWS Console, go to **Amazon Bedrock:**

    ![Screenshot 42](images/image42.png)

2. Click the **“Inference profiles**” option on the left side of the screen (the option is highlighted in the image):

    ![Screenshot 43](images/image43.png)

3. Copy the inference profile ID of your preferred LLM model (in the image below, we highlighted the inference profile ID for Claude 3.5 Haiku):

    ![Screenshot 44](images/image44.png)

4. Note the **Inference Profile ID**, for example:

    - `apac.anthropic.claude-3-5-sonnet-20240620-v1:0`

    - `apac.anthropic.claude-3-7-sonnet-20250219-v1:0`

**Security tip**: Treat these credentials as **secrets**. Use environment variables or a secret manager for real projects; never hard‑code them into SQL.

---

### 6.2.3. Create Bedrock Connection via Confluent CLI

1. Log in and select the correct environment:

    ```
    confluent login
    confluent environment list
    confluent environment use <env-id>
    ```

2. Create the Flink connection (replace placeholders):

    ```
    confluent flink connection create bedrock-connection
    --cloud aws
    --region <flink_region>
    --type bedrock
    --endpoint https://bedrock-runtime.<bedrock_region>.amazonaws.com/model/<inference_profiles_i d>/invoke
    --aws-access-key $AWS_ACCESS_KEY_ID
    --aws-secret-key $AWS_SECRET_ACCESS_KEY
    --aws-session-token $AWS_SESSION_TOKEN
    ```

    **Example (Singapore / `ap-southeast-1`, Claude 3.5 Sonnet):**

    ```bash
    confluent flink connection create bedrock-connection
    --cloud aws
    --region ap-southeast-3
    --type bedrock
    --endpoint https://bedrock-runtime.ap-southeast-1.amazonaws.com/model/apac.anthropic.claude-3 -5-sonnet-20240620-v1:0/invoke
    --aws-access-key "$AWS_ACCESS_KEY_ID"
    --aws-secret-key "$AWS_SECRET_ACCESS_KEY"
    --aws-session-token "$AWS_SESSION_TOKEN"
    ```

    To delete the connection later:

    ```bash
    confluent flink connection delete bedrock-connection
    --cloud aws
    --region ap-southeast-3
    --environment <env-id>
    ```

    Make sure **credentials, inference profile ID, and region** match what you noted in 6.2.1.


### 6.2.4. Create Bedrock Connection via Confluent Cloud UI (Optional)

This step explains how you can create a Bedrock connection through Confluent Cloud UI. This step is optional if you have performed the “6.2.3. Create Bedrock Connection via Confluent CLI” step.

Open your environment and click the “Integrations” option (the option is highlighted in the image below):

![Screenshot 45](images/image45.png)

Click the “Connections” tab (the tab is highlighted in the image below) and click the “Add connection” button:

![Screenshot 46](images/image46.png)

Click the “Amazon Bedrock” option, then click the Continue button:

![Screenshot 47](images/image47.png)

Now we need to fill this form with our Bedrock endpoint and AWS credentials:

![Screenshot 48](images/image48.png)

The Bedrock endpoint should be in this format:

    - https://bedrock-runtime.**\<aws_region_code>**.amazonaws.com/model/**\<inferenc e_profiles_id>**/invoke

For the inference profiles ID, you can get it by following the “6.2.2. Getting the LLM Model Endpoint” section. You can find an example of an inference profile ID belonging to Claude 3.5 Haiku LLM model in the North Virginia (us-east-1) region below:

    - us.anthropic.claude-3-5-haiku-20241022-v1:0

Combine the Bedrock endpoint, region code, and the inference profile id to create the complete Bedrock endpoint.

The completed Bedrock endpoint should look like this (the below endpoint is for a Bedrock endpoint in the us-east-1 region using Claude 3.5 Haiku:

    - https://bedrock-runtime.**us-east-1**.amazonaws.com/model/**us.anthropic.clau de-3-5-haiku-20241022-v1:0**/invoke

Insert the Bedrock endpoint to the Confluent Cloud UI:

![Screenshot 49](images/image49.png)

Insert the AWS credentials that you got from step 5 of the “6.2.1. Getting the AWS Credentials” section, and then click the “Continue” button:

![Screenshot 50](images/image50.png)

Fill the connection name, cloud provider, and the region with the following options:

- Connection name: bedrock-connection
- Cloud provider: AWS
- Region: Singapore (ap-southeast-1) **(Please make sure that the region you choose match the Kafka Cluster’s and the Flink Compute Pool’s region you chose earlier)**

Then, click the “Create connection” button:
![Screenshot 51](images/image51.png)

---

## 6.3. Create AI Model in Flink SQL

You now define a Flink AI model that sends the `prompt_text` from `ai_bedrock_prompts` to Bedrock and receives back an explanation.

```
CREATE MODEL RiskAgentModel
INPUT (
    `prompt` VARCHAR(2147483647)
)
OUTPUT (
    `analysis` VARCHAR(2147483647)
)
WITH (
    'task' = 'text_generation',
    'provider' = 'bedrock',
    'bedrock.params.max_tokens' = '500',
    'bedrock.connection' = 'bedrock-connection',
    'bedrock.system_prompt' = '
    You are a senior risk analyst at a retail bank.
    You receive risk summaries for customer accounts, including:
    - Total risk events.
    - Events due to withdrawals.
    - Events due to FX exposure.
    - Time of last risk event.

    Your task:
    1) Explain in clear language why this customer is risky or not.
    2) Highlight the main drivers (withdrawals, FX, recency).
    3) Suggest 2–3 next actions for the risk management team.

    Keep the answer short and actionable for an operations team.
    '
);
```

## 6.4. Create Result Table (New Topic for AI Output)

Create a managed Flink table to store model responses.

This will be backed by a **new Kafka topic** for AI results.

```
CREATE TABLE high_risk_snapshot (
    account_number STRING,
    risk_event_count BIGINT,
    withdraw_flag_count BIGINT,
    fx_flag_count BIGINT,
    last_event_time TIMESTAMP_LTZ(3),
    PRIMARY KEY (account_number) NOT ENFORCED
);
```

Behind the scenes, Flink will write the LLM outputs into the Kafka topic backing `high_risk_snapshot` (your “result” topic).

Calculate the aggregation value and then insert it to the `high_risk_snapshot` topic:

```
INSERT INTO high_risk_snapshot
SELECT
    account_number,
    COUNT(*) AS risk_event_count,
    SUM(CASE WHEN withdraw_flag = 'YES' THEN 1 ELSE 0 END) AS withdraw_flag_count,
    SUM(CASE WHEN fx_flag = 'YES' THEN 1 ELSE 0 END) AS fx_flag_count,  
    MAX(timestamp) AS last_event_time
FROM flagged_transactions
GROUP BY account_number;
```

Change the table’s changelog mode to “append”:

```
ALTER TABLE high_risk_snapshot SET ('changelog.mode' = 'append');
```

## 6.5 Invoke the Model and Write Results to the Result Topic

Now call the LLM for each row and insert the responses into `ai_bedrock_results`.

```
CREATE TABLE ai_bedrock_results
AS
SELECT
    h.account_number,
    p.analysis
FROM high_risk_snapshot AS h,
LATERAL TABLE (
    ML_PREDICT(
        'RiskAgentModel',
        CONCAT(
        'account_number', CAST(h.account_number AS STRING),
        ', risk_event_count', CAST(h.risk_event_count AS STRING),
        ', withdraw_flag_count: ', CAST(h.withdraw_flag_count AS STRING),  
        ', fx_flag_count: ', CAST(h.fx_flag_count AS STRING),
        ', last_event_time: ', CAST(h.last_event_time AS STRING)
        )
    )
) AS p(analysis);
```

Quick check:

```
SELECT * FROM ai_bedrock_results LIMIT 10;
```

You should see, per `account_number`, a short **AI-generated risk explanation and recommended actions**, continuously updated as new high‑risk accounts are summarized.

---

# 7. Final Checklist

1. **Phase 1 – Flink + Faker**

    - [ ] `card_transactions` working.

    - [ ] `retail_customers` working.

    - [ ] `city_discounts` working.

2. **Phase 2 – Risk Detection**

    - [ ] Global withdrawal KPI query runs.

    - [ ] Rolling withdrawal risk query (WITHDRAW_FLAG) runs.

    - [ ] Rolling FX exposure query (FX_FLAG) runs.

    - [ ] `flagged_transactions` table populated.

    - [ ] `fx_risk_alerts` and `withdrawal_risk_alerts` populated.

    - [ ] Merchant failure KPI query (TUMBLE) runs.


3. **Phase 3 – Enrichment & Patterns**

    - [ ] `discounted_transactions` table populated.

    - [ ] `card_transactions_with_customer` view returns joined data.

    - [ ] `merchant_failure_patterns` contains detected patterns.

4. **Phase 4 – Optional: Tableflow + DuckDB**

    - [ ] Kafka topics `bank.flagged-transactions`, `bank.discounted-transactions` receive data.

    - [ ] Tableflow enabled on both topics.

    - [ ] DuckDB connected to Tableflow and queries succeed.

Following this tutorial from beginning to end will take you from **basic Flink streaming** to a **modern data stack** for real-time banking risk and promotions.