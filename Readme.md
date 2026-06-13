# IoT Data Pipeline: MySQL to AWS Cloud — Complete Beginner's Guide

> **Who this guide is for:** Absolute beginners. You do not need to know AWS deeply. Every step is written as a numbered action — click this, paste that, check this value. Every piece of code you need is included inline.
>
> **What you will build:** A fully working IoT data pipeline on AWS — from simulated sensor devices all the way to BI dashboards — following the exact architecture shown in the diagram.
>
> **Golden Rule:** Follow every step **in the exact order written**. Each phase creates resources that the next phase depends on. Skipping ahead will break things.

---

## 📋 Table of Contents

| # | Phase | What You Build |
|---|-------|---------------|
| — | [Architecture Overview](#-architecture-overview) | Understand what you're building before touching AWS |
| — | [Prerequisites](#-prerequisites--do-these-before-touching-aws) | Local setup + AWS account preparation |
| 0 | [VPC + Security Groups](#phase-0--vpc--security-groups) | The private network your entire architecture lives in |
| 1 | [IAM Roles + EC2 Instances](#phase-1--iam-roles--ec2-instances) | The MySQL server and Bastion Host (simulated on-premise) |
| 2 | [AWS Secrets Manager](#phase-2--aws-secrets-manager) | Secure credential storage for Lambda |
| 3 | [Lambda + DynamoDB Setup](#phase-3--lambda-function--dynamodb-setup) | The data writer + NoSQL metrics table |
| 4 | [IoT Core + Kinesis Firehose](#phase-4--iot-core--kinesis-firehose) | Simulated IoT sensors + data delivery pipeline |
| 5 | [AWS DMS Migration](#phase-5--aws-dms-migration) | Copy MySQL data to RDS + S3 |
| 6 | [AWS Glue ETL](#phase-6--aws-glue-etl-apache-spark) | Transform raw data into analytics-ready format |
| 7 | [DynamoDB + Grafana Verification](#phase-7--dynamodb--grafana-verification--visualization) | Verify metrics are flowing + build dashboards |
| 8 | [Athena + QuickSight](#phase-8--athena--quicksight-analytics) | SQL queries + BI dashboards |
| 9 | [End-to-End Verification](#phase-9--end-to-end-pipeline-verification) | Confirm everything is connected |
| 10 | [Cleanup](#phase-10--cleanup--cost-management) | Delete all resources in the correct order |
| — | [Troubleshooting](#-troubleshooting-guide) | Fix common problems |
| — | [Quick Reference](#-quick-reference--all-resource-names) | All resource names in one place |

---

## 🏗 Architecture Overview

### What This Architecture Does

```
═══════════════════════════════════════════════════════════════════════
  ON-PREMISE DATA CENTER SIMULATION  (the dashed box in the diagram)
═══════════════════════════════════════════════════════════════════════

  [IoT Sensors]  ──────────────────►  AWS IoT Core
  (simulated via                      (iot-sensor-device-01)
   MQTT Test Client)                        │
                                            │  IoT Rule
                                            ▼
                                    Kinesis Firehose  ──────────────►  S3 Backup Bucket
                                    (iot-sensor-                        (DRP Strategy)
                                     delivery-stream)
                                            │
                                            │  calls Lambda as processor
                                            ▼
                                    Lambda MySQL Writer
                                    (lambda-mysql-writer)
                                    uses credentials from ──────────►  AWS Secrets Manager
                                            │
                                            ▼
                              ┌─────────────────────────────────────────┐
                              │   Private Subnet — private-subnet-1      │
                              │   (both EC2 instances share this subnet) │
                              │                                          │
                              │  ┌──────────────────────────────┐        │
                              │  │  MySQL DB on EC2              │        │
                              │  │  (mysql-server-ec2)           │        │
                              │  │  [socat: DB port open]        │        │
                              │  └──────────────────────────────┘        │
                              │                                          │
                              │  ┌──────────────────────────────┐        │
                              │  │  Bastion Host EC2             │        │
                              │  │  (bastion-host-ec2)           │        │
                              │  │  [SSM — no SSH needed]        │        │
                              │  └──────────────────────────────┘        │
                              └─────────────────────────────────────────┘

═══════════════════════════════════════════════════════════════════════
  AWS CLOUD  (outside the dashed box)
═══════════════════════════════════════════════════════════════════════

         MySQL on EC2 ──────────► AWS DMS ──────────────────┬──────────────────────────►  AWS RDS MySQL
                                                             │                             (rds-iot-mysql)
                                                             │
                                                             ▼
                                                     S3 Raw Bucket
                                                     (dms-output/)
                                                             │
                                                             ▼
                                                   AWS Glue + Apache Spark
                                                   (iot-raw-to-enriched)
                                                          │       │
                                            ┌─────────────┘       └──────────────┐
                                            ▼                                    ▼
                                      Amazon DynamoDB                   S3 Enriched Bucket
                                      (iot-metrics-table)               (partitioned Parquet)
                                            │                                    │
                                            ▼                                    ▼
                                   Grafana Dashboards                      AWS Athena
                                   (Visualization app)                     (SQL queries)
                                                                                │
                                                                                ▼
                                                                      Amazon QuickSight
                                                                      (BI Reports / Dashboards)
```

---

### What Each Service Does (Plain English)

> 💡 Read this whole table before touching AWS. It will make every step make sense.

| Service | Plain-English Role |
|---------|-------------------|
| **AWS IoT Core** | Receives fake "sensor" MQTT messages from your browser. Authenticates the device and forwards each message to Kinesis Firehose via a rule. |
| **Kinesis Firehose** | A message buffer and delivery pipe. Calls Lambda to process each message, then saves a backup copy to S3. It is NOT a database — it is a delivery truck. |
| **AWS Lambda** | A small serverless function that Firehose calls for every message. Lambda unpacks the JSON and INSERTs the data into MySQL on EC2. Lambda does NOT write to DynamoDB — that is Glue's job after migration. |
| **EC2 MySQL (mysql-server-ec2)** | Simulates the old "on-premise" company database. Runs MariaDB inside a private VPC — no public internet access. This is the legacy system being migrated. |
| **EC2 Bastion Host (bastion-host-ec2)** | A jump server. Its only job is giving you a terminal inside the VPC so you can run MySQL commands manually. No public IP, no SSH port — connected via AWS SSM only. |
| **AWS Secrets Manager** | A secure vault for the MySQL password. Lambda retrieves the credentials from here at runtime — no passwords hardcoded anywhere. |
| **AWS DMS** | Database Migration Service. Copies data from EC2 MySQL → to both RDS MySQL and S3 Raw Bucket. Keeps syncing new rows continuously using CDC (Change Data Capture). |
| **Amazon RDS MySQL** | A fully managed MySQL database in the cloud. The cloud replacement for the EC2 MySQL server. DMS continuously syncs data into it. |
| **S3 Raw Bucket** | Receives raw CSV files from DMS. No transformation — exactly what was in MySQL. |
| **S3 Enriched Bucket** | Receives cleaned, enriched Parquet files from Glue. This is what Athena and QuickSight read from. |
| **AWS Glue + Apache Spark** | Reads the raw CSVs from S3, adds enrichment columns (temp categories, humidity status), deduplicates, and writes to two destinations: partitioned Parquet files in the S3 Enriched bucket AND enriched sensor metrics into Amazon DynamoDB. |
| **Amazon Athena** | Serverless SQL — queries the S3 Enriched bucket directly using standard SQL. No servers to manage, you pay per query. |
| **Amazon DynamoDB** | A serverless NoSQL database. AWS Glue writes enriched sensor metrics here after processing. Free tier covers 25 GB storage and 200 million requests/month — no cost for this project. Grafana reads from it directly via the DynamoDB data source plugin. |
| **Amazon Managed Grafana** | The visualization app. Connects to DynamoDB and displays enriched sensor metrics — temperature, humidity, device timelines — as live dashboards. Includes 1 free active editor user, sufficient for this project. |

---

### Why Two EC2 Instances?

```
EC2 #1  mysql-server-ec2  (Private Subnet)
│  Runs MariaDB (MySQL-compatible).
│  This is the "legacy on-premise server" being migrated.
│  No public IP. Never accessible from the internet.
└─ Lambda INSERTs IoT data here. DMS reads from here.

EC2 #2  bastion-host-ec2  (Private Subnet)
│  A jump server — nothing else runs on it.
│  Lets YOU get a terminal inside the VPC to run SQL commands manually.
│  No public IP. No SSH port open.
└─ You connect to it via AWS SSM Session Manager (browser-based terminal).
```

### Why SSM Instead of SSH?

SSM Session Manager lets you connect to EC2 instances **without opening any inbound port, without a public IP, and without SSH keys.** The EC2 instance's SSM Agent opens an outbound HTTPS connection to the SSM service via a VPC Endpoint. All communication stays inside AWS's private network. This is more secure and simpler than SSH.

### Why VPC Endpoints Instead of a NAT Gateway?

This architecture has **no public subnets and no NAT Gateway.** Instead, it uses VPC Endpoints — private tunnels from inside the VPC directly to AWS services. VPC Endpoints are cheaper (Gateway type is free), more secure (traffic never touches the internet), and match the architecture diagram exactly.

---

## ✅ Prerequisites — Do These Before Touching AWS

> ⚠️ Complete ALL of steps 2.1 through 2.4 before opening the AWS Console. If you skip the PyMySQL layer step, you will be blocked in Phase 3.

---

### 2.1 — Accounts and Tools Required

| Requirement | Details | How to Get It |
|-------------|---------|---------------|
| **AWS Account** | Use an IAM user with admin permissions — **never use root** | [aws.amazon.com](https://aws.amazon.com) |
| **AWS CLI v2** | Command-line tool for AWS | [aws.amazon.com/cli](https://aws.amazon.com/cli) — run `aws configure` after install |
| **Python 3.9+** | Required for building the Lambda layer | [python.org](https://python.org) |
| **pip** | Python package installer — comes with Python | Already included with Python |
| **zip utility** | For compressing the Lambda layer | Built into Mac/Linux. Windows: use 7-Zip or WSL |
| **MySQL Client** | For running SQL commands locally | MySQL Workbench or `mysql` CLI |
| **QuickSight Signup** | Sign up BEFORE Phase 8 | [quicksight.aws.amazon.com](https://quicksight.aws.amazon.com) |
| **Single AWS Region** | Pick ONE region (e.g., `us-east-1`) and use it for EVERY resource | Choose in AWS Console top-right |

---

### 2.2 — IAM Permissions Required

Create an IAM user (not root) and attach these managed policies:

```
AmazonIoTFullAccess
AmazonKinesisFirehoseFullAccess
AWSLambda_FullAccess
AmazonS3FullAccess
AmazonEC2FullAccess
SecretsManagerReadWrite
DatabaseAdministrator
AWSGlueConsoleFullAccess
AmazonAthenaFullAccess
AmazonDynamoDBFullAccess
AmazonGrafanaFullAccess
CloudWatchFullAccess
IAMFullAccess
```

---

### 2.3 — Cost Warning

> ⚠️ Estimated daily cost while all resources are running: **$3–$10/day.** The biggest cost drivers are the **DMS Replication Instance** and **RDS instance.** There is no NAT Gateway cost in this architecture — AWS service access uses VPC Endpoints instead. Always delete resources after testing using the cleanup order in Phase 10.

---

### 2.4 — Build the PyMySQL Lambda Layer (Do This on Your Local Machine NOW)

> ⚠️ **Do this on your laptop BEFORE opening the AWS Console.** Lambda's Python 3.11 runtime does NOT include `pymysql`. Without this layer, Lambda will crash with `ModuleNotFoundError: No module named 'pymysql'` on every invocation.

**On Mac or Linux — open Terminal:**

```bash
# Step 1: Create the folder structure
mkdir pymysql-layer
cd pymysql-layer
mkdir python

# Step 2: Install pymysql into the python/ folder
pip install pymysql -t python/

# Step 3: Zip it up
zip -r pymysql-layer.zip python/

# Step 4: Verify the zip was created
ls -lh pymysql-layer.zip
# You should see a file around 100-200KB
```

**On Windows — open Command Prompt:**

```cmd
mkdir pymysql-layer
cd pymysql-layer
mkdir python
pip install pymysql -t python\
```

Then open File Explorer → navigate to the `pymysql-layer` folder → right-click the `python` folder → **Send to → Compressed (zipped) folder** → rename the result to `pymysql-layer.zip`.

> ✅ Move `pymysql-layer.zip` to your Desktop. You will upload it in Phase 3.

---

## Phase 0 — VPC + Security Groups

**Goal:** Create the private VPC network, add VPC Endpoints so private resources can reach AWS services without a NAT Gateway, then create all security groups and wire their rules together.

**Time estimate:** 30–45 minutes

> ⚠️ **Why do all security groups need to exist before wiring the rules?** Because the rules reference each other. For example, `mysql-ec2-sg` needs a rule that says "allow from `lambda-sg`" — but `lambda-sg` must exist first. Creating all groups as empty shells first, then adding cross-reference rules, is the only way to avoid chicken-and-egg errors.

---

### Step 0.1 — Create the VPC

1. Open the **AWS Console → VPC → Your VPCs → Create VPC**
2. Select **"VPC only"** (you will create subnets manually)
3. Fill in:
   - **Name tag:** `iot-migration-vpc`
   - **IPv4 CIDR block:** `10.0.0.0/16`
   - **Tenancy:** Default
4. Click **Create VPC**

> 📋 After creation, click the VPC and copy the **VPC ID** (looks like `vpc-0a1b2c3d4e5f`). You need it for every subsequent step in this phase.

---

### Step 0.2 — Create 2 Private Subnets

This architecture uses **private subnets only.** There are no public subnets, no Internet Gateway, and no NAT Gateway. AWS service access goes through VPC Endpoints (Step 0.4).

The diagram shows **one private subnet** containing both EC2 instances. You need a second subnet in a different Availability Zone because AWS RDS and DMS **require** their subnet groups to span at least 2 AZs — this is a hard AWS requirement, not an architectural choice. Both EC2 instances go in `private-subnet-1`. `private-subnet-2` exists only to satisfy the RDS/DMS subnet group minimum.

1. Go to **VPC → Subnets → Create subnet**
2. VPC: select `iot-migration-vpc`
3. Click **Add new subnet** to add both subnets in one operation:

| Subnet Name | Availability Zone | IPv4 CIDR | Purpose |
|-------------|-------------------|-----------|---------|
| `private-subnet-1` | `[your-region]-a` (e.g., `us-east-1a`) | `10.0.1.0/24` | Both EC2s + Lambda |
| `private-subnet-2` | `[your-region]-b` (e.g., `us-east-1b`) | `10.0.2.0/24` | RDS + DMS subnet group (AWS multi-AZ requirement only) |

> 💡 Both EC2 instances (MySQL server and Bastion Host) go into `private-subnet-1` — matching the single private subnet shown in the architecture diagram. `private-subnet-2` is a technical necessity for RDS/DMS, not a separate logical zone.

4. Click **Create subnet**
5. For **each of the 2 subnets:** select it → **Actions → Edit subnet settings** → confirm **"Auto-assign public IPv4 address"** is **disabled (off)** → Save

---

### Step 0.3 — Create a Private Route Table

1. Go to **VPC → Route tables → Create route table**
2. **Name:** `private-rt` | **VPC:** `iot-migration-vpc`
3. Click **Create route table**
4. Select `private-rt` → click **Subnet associations tab → Edit subnet associations**
5. Check both private subnets (`private-subnet-1` and `private-subnet-2`) → **Save associations**

> 📋 This route table has only one route: `10.0.0.0/16 → local` (the default). No internet gateway, no NAT Gateway — traffic stays inside the VPC. AWS services are reached through VPC Endpoints in the next step.

---

### Step 0.4 — Create VPC Endpoints (Replaces NAT Gateway)

VPC Endpoints give your private resources (Lambda, EC2, DMS) direct access to AWS services like SSM, Secrets Manager, and S3 — without any internet routing.

You need to create **7 VPC Endpoints.** First create the security group that all Interface Endpoints will use.

**First: Create the VPC Endpoint Security Group (`vpce-sg`)**

1. Go to **VPC → Security Groups → Create security group**
2. Fill in:
   - **Name:** `vpce-sg`
   - **Description:** `VPC Endpoint SG — allow HTTPS from VPC`
   - **VPC:** `iot-migration-vpc`
3. **Inbound rules → Add rule:**
   - Type: `HTTPS` | Port: `443` | Source: `10.0.0.0/16` | Description: `HTTPS from entire VPC`
4. **Outbound rules:** leave the default (All traffic)
5. Click **Create security group**
6. Note the **Security Group ID** — you will select it when creating each endpoint below.

**Now create each endpoint:**

For each endpoint: go to **VPC → Endpoints → Create endpoint**. Common settings for all **Interface** type endpoints:
- VPC: `iot-migration-vpc`
- Subnets: check **both** private subnets (`private-subnet-1` and `private-subnet-2`)
- Security group: `vpce-sg`
- Enable Private DNS Name: **Yes**

---

#### Endpoint 1 — SSM (Session Manager)
- **Service name:** search for `ssm` → select `com.amazonaws.[your-region].ssm`
- **Type:** Interface
- Subnets + SG as above → **Create endpoint**

#### Endpoint 2 — SSM Messages
- **Service name:** `com.amazonaws.[your-region].ssmmessages`
- **Type:** Interface → same settings

#### Endpoint 3 — EC2 Messages
- **Service name:** `com.amazonaws.[your-region].ec2messages`
- **Type:** Interface → same settings

#### Endpoint 4 — Secrets Manager
- **Service name:** `com.amazonaws.[your-region].secretsmanager`
- **Type:** Interface → same settings

#### Endpoint 5 — Kinesis Firehose
- **Service name:** `com.amazonaws.[your-region].kinesis-firehose`
- **Type:** Interface → same settings

#### Endpoint 6 — S3 (Gateway type — FREE, no security group needed)
- **Service name:** `com.amazonaws.[your-region].s3`
- **Type:** **Gateway** ← this is different from the others
- **Route tables:** check `private-rt`
- No security group needed for Gateway type
- Click **Create endpoint**

> 💡 S3 Gateway Endpoints are free. They add an S3 route directly to your route table — traffic to S3 goes through AWS's internal backbone, not the internet.

#### Endpoint 7 — CloudWatch Logs (for Lambda and EC2 logs)
- **Service name:** `com.amazonaws.[your-region].logs`
- **Type:** Interface → same settings as other Interface endpoints

> ✅ After all 7 endpoints are created, your private resources can securely reach all required AWS services without any internet access.

> 💡 **Why no Timestream VPC Endpoint?** This architecture originally used Timestream, but it was closed to new AWS accounts on June 20, 2025. The replacement is Amazon DynamoDB, which is a public AWS service endpoint — no VPC Endpoint is needed. DynamoDB is accessed by AWS Glue directly via IAM over the public internet from Glue's managed compute environment outside your VPC.

---

### Step 0.5 — Create All 6 Security Groups (Empty Shells First)

> 📋 `vpce-sg` was already created in Step 0.4. Create the remaining 5 below.

For each group: **VPC → Security Groups → Create security group.** Fill in the name, description, and VPC. Leave **inbound rules empty** for now. Leave **outbound rules as the default**. Click **Create security group.** Note each Group ID.

**Security Group 1: `lambda-sg`**
- Name: `lambda-sg`
- Description: `Lambda MySQL writer SG`
- VPC: `iot-migration-vpc`
- Inbound: none | Outbound: default (All traffic)

**Security Group 2: `mysql-ec2-sg`**
- Name: `mysql-ec2-sg`
- Description: `MySQL EC2 private instance SG`
- VPC: `iot-migration-vpc`
- Inbound: none | Outbound: default

**Security Group 3: `bastion-sg`**
- Name: `bastion-sg`
- Description: `Bastion host SG — SSM only, no SSH`
- VPC: `iot-migration-vpc`
- **Inbound: intentionally empty.** The Bastion is accessed via SSM — no inbound port is needed at all.
- Outbound: default

**Security Group 4: `rds-sg`**
- Name: `rds-sg`
- Description: `RDS MySQL target SG`
- VPC: `iot-migration-vpc`
- Inbound: none | Outbound: default

**Security Group 5: `dms-sg`**
- Name: `dms-sg`
- Description: `DMS replication instance SG`
- VPC: `iot-migration-vpc`
- Inbound: none | Outbound: default

---

### Step 0.6 — Wire the Security Group Rules

Now that all 6 groups exist, add the cross-reference rules. For each group below, go to **VPC → Security Groups → select the group → Edit inbound/outbound rules.**

#### `lambda-sg` — Edit Outbound Rules
1. Select `lambda-sg` → **Outbound rules → Edit outbound rules**
2. **Delete** the default "All traffic" rule
3. Add these 3 rules:

| Type | Port | Destination | Description |
|------|------|-------------|-------------|
| Custom TCP | 3306 | `mysql-ec2-sg` | Lambda to MySQL |
| HTTPS | 443 | `vpce-sg` | Lambda to Secrets Manager (via VPC Endpoint) |

4. Click **Save rules**

> 💡 Lambda has no internet access (no NAT Gateway). It reaches Secrets Manager via the Interface VPC Endpoint, which carries the `vpce-sg` security group. That is why the outbound destination is `vpce-sg`, not `0.0.0.0/0`.
> ⚠️ The HTTPS 443 rule to `vpce-sg` covers Secrets Manager only — Lambda has no interaction with DynamoDB. DynamoDB is written by AWS Glue (Phase 6) from outside the VPC using the public DynamoDB endpoint directly via IAM.

#### `mysql-ec2-sg` — Edit Inbound Rules
1. Select `mysql-ec2-sg` → **Inbound rules → Edit inbound rules**
2. Add these 3 rules:

| Type | Port | Source | Description |
|------|------|--------|-------------|
| MySQL/Aurora | 3306 | `lambda-sg` | From Lambda writer |
| MySQL/Aurora | 3306 | `bastion-sg` | From Bastion (for manual SQL) |
| MySQL/Aurora | 3306 | `dms-sg` | From DMS replication |

3. Click **Save rules**

#### `rds-sg` — Edit Inbound Rules
1. Select `rds-sg` → **Inbound rules → Edit inbound rules**
2. Add these 2 rules:

| Type | Port | Source | Description |
|------|------|--------|-------------|
| MySQL/Aurora | 3306 | `dms-sg` | From DMS (replication target) |
| MySQL/Aurora | 3306 | `bastion-sg` | From Bastion (for verification) |

3. Click **Save rules**

#### `dms-sg` — Edit Outbound Rules
1. Select `dms-sg` → **Outbound rules → Edit outbound rules**
2. **Delete** the default "All traffic" rule
3. Add these 4 rules:

| Type | Port | Destination | Description |
|------|------|-------------|-------------|
| Custom TCP | 3306 | `mysql-ec2-sg` | DMS to source MySQL |
| Custom TCP | 3306 | `rds-sg` | DMS to target RDS |
| HTTPS | 443 | `vpce-sg` | DMS to Interface VPC Endpoints |
| HTTPS | 443 | `pl-63a5400a` | DMS to S3 via Gateway Endpoint |

4. Click **Save rules**

> ⚠️ **The S3 prefix list rule (`pl-63a5400a`) is critical.** Without it, the DMS S3 endpoint connection test fails with "Application-Status: 1020912, Failed to connect to database" even though the S3 Gateway VPC Endpoint exists and the route table is correct. The S3 Gateway Endpoint works at the route table level, but the security group still needs an explicit HTTPS egress rule to the S3 prefix list (`pl-63a5400a` in us-east-1) to allow the traffic through. This is the most common cause of DMS-to-S3 connectivity failures in private subnets.
>
> If you already created `dms-sg` without this rule, add it via CloudShell:
> ```bash
> aws ec2 authorize-security-group-egress \
>   --group-id <your-dms-sg-id> \
>   --ip-permissions IpProtocol=tcp,FromPort=443,ToPort=443,PrefixListIds='[{PrefixListId=pl-63a5400a}]' \
>   --region us-east-1
> ```

5. Click **Save rules**

> ✅ `bastion-sg` has **zero inbound rules** — correct by design. All bastion access goes through SSM, which needs no open port.

**Security group wiring summary:**

```
Your Browser
    │  (SSM Session Manager — via SSM VPC Endpoints, no open port)
    ▼
bastion-sg  ──outbound default──►  reaches MySQL EC2 via VPC-internal routing
    │
    │  port 3306 allowed on mysql-ec2-sg
    ▼
mysql-ec2-sg  ◄── inbound 3306 from: lambda-sg, bastion-sg, dms-sg

lambda-sg  ──outbound 3306──►  mysql-ec2-sg
           ──outbound 443 ──►  vpce-sg  (Secrets Manager endpoint)

dms-sg  ──outbound 3306──►  mysql-ec2-sg
        ──outbound 3306──►  rds-sg
        ──outbound 443 ──►  vpce-sg       (Interface VPC Endpoints)
        ──outbound 443 ──►  pl-63a5400a   (S3 Gateway Endpoint prefix list)

rds-sg  ◄── inbound 3306 from: dms-sg, bastion-sg

vpce-sg  ◄── inbound 443 from: 10.0.0.0/16  (the entire VPC)
```

---

## Phase 1 — IAM Roles + EC2 Instances

**Goal:** Create the IAM role that enables SSM access, then launch both EC2 instances (MySQL server and Bastion Host) in private subnets. Verify SSM connectivity before moving on.

**Time estimate:** 20–30 minutes + 3–4 minutes waiting for EC2 initialization

> ⚠️ **Do not proceed to Phase 2 until Step 1.4 (SSM verification) passes.** If SSM is broken, you cannot access either EC2 instance, and the entire project is blocked from Phase 5 onward.

---

### Step 1.1 — Create the EC2 IAM Role for SSM

Both EC2 instances need this role to register with AWS Systems Manager.

1. Go to **IAM → Roles → Create role**
2. **Trusted entity type:** AWS service
3. **Use case:** EC2 → click **Next**
4. Search for and check: `AmazonSSMManagedInstanceCore`
5. Click **Next**
6. **Role name:** `ec2-ssm-role`
7. Click **Create role**

---

### Step 1.2 — Launch the MySQL EC2 Instance

This EC2 is the simulated "on-premise legacy database server." It runs MariaDB (which is MySQL-compatible) inside the VPC with no public internet access.

1. Go to **EC2 → Instances → Launch instances**
2. Fill in:
   - **Name:** `mysql-server-ec2`
   - **AMI:** Amazon Linux 2023 AMI (Free tier eligible)
   - **Instance type:** `t2.micro` (free tier) or `t3.small` for better performance
   - **Key pair:** Select **"Proceed without a key pair"** — you will use SSM, not SSH
3. **Network settings → Edit:**
   - VPC: `iot-migration-vpc`
   - Subnet: select **`private-subnet-1`**
   - Auto-assign public IP: **Disable**
   - Firewall: **Select existing security group** → choose `mysql-ec2-sg`
4. **Advanced details:**
   - IAM instance profile: `ec2-ssm-role`
   - Storage: **20 GB gp3**
5. Expand **User data** → paste this entire script exactly as shown:

```bash
#!/bin/bash
# ─────────────────────────────────────────────────────────────────────
# MySQL EC2 User Data Script
# This runs automatically the first time the EC2 instance boots.
# It installs MariaDB, creates the IoT database, and configures
# binary logging so that AWS DMS can use CDC replication.
# ─────────────────────────────────────────────────────────────────────

# Update all packages to latest
yum update -y

# Install MariaDB (MySQL-compatible, available in Amazon Linux 2023 repos)
dnf install -y mariadb105-server

# Start MariaDB and enable it to auto-start on every reboot
systemctl start mariadb
systemctl enable mariadb

# Set the root password
mysql -e "ALTER USER 'root'@'localhost' IDENTIFIED BY 'YourStrongPass123!';"
mysql -e "FLUSH PRIVILEGES;"

# Create the IoT database, the readings table, and the application user
mysql -u root -p'YourStrongPass123!' -e "
  CREATE DATABASE IF NOT EXISTS iot_database;

  USE iot_database;

  CREATE TABLE IF NOT EXISTS iot_readings (
    id             INT AUTO_INCREMENT PRIMARY KEY,
    device_id      VARCHAR(100) NOT NULL,
    temperature    DECIMAL(5,2),
    humidity       DECIMAL(5,2),
    timestamp_utc  DATETIME,
    created_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_device_id (device_id),
    INDEX idx_timestamp  (timestamp_utc)
  );

  CREATE USER IF NOT EXISTS 'iot_user'@'%' IDENTIFIED BY 'IotUserPass456!';
  GRANT ALL PRIVILEGES ON iot_database.* TO 'iot_user'@'%';
  -- DMS CDC requires REPLICATION SLAVE + CLIENT for binlog reading,
  -- SHOW VIEW for any views on replicated schemas,
  -- and LOCK TABLES for consistent full-load reads.
  GRANT REPLICATION SLAVE, REPLICATION CLIENT, SHOW VIEW, LOCK TABLES ON *.* TO 'iot_user'@'%';
  FLUSH PRIVILEGES;
"

# ─────────────────────────────────────────────────────────────────────
# IMPORTANT: On Amazon Linux 2023, the MariaDB config file is:
#   /etc/my.cnf.d/mariadb-server.cnf
# NOT the old /etc/my.cnf — the sed command below targets the correct file.
# ─────────────────────────────────────────────────────────────────────

# Allow MariaDB to accept connections from any IP inside the VPC
sed -i 's/^bind-address.*/bind-address = 0.0.0.0/' /etc/my.cnf.d/mariadb-server.cnf

# If bind-address line doesn't exist at all, add it under [mysqld]
grep -q '^bind-address' /etc/my.cnf.d/mariadb-server.cnf || \
  sed -i '/^\[mysqld\]/a bind-address = 0.0.0.0' /etc/my.cnf.d/mariadb-server.cnf

# Enable binary logging — REQUIRED for DMS CDC (Change Data Capture)
cat >> /etc/my.cnf.d/mariadb-server.cnf << 'MYCNF'
log-bin=mysql-bin
binlog_format=ROW
# FULL row images are required by DMS CDC — the default MINIMAL only logs
# changed columns, which causes DMS to miss context needed for full replication.
binlog_row_image=FULL
server-id=1
expire_logs_days=3
MYCNF

# Restart MariaDB to apply all configuration changes
systemctl restart mariadb

# Install socat — used for port forwarding if needed; installed as shown in the architecture diagram
# NOTE: socat is NOT required for normal Lambda/DMS connectivity in this project.
# Lambda and DMS connect directly to MySQL on port 3306. socat would only be needed
# if you wanted to manually forward a local port into the VPC (advanced usage only).
yum install -y socat

# Write a log file so you can verify this script ran successfully
echo "=== User Data completed at $(date) ===" >> /var/log/iot-setup.log
mysql -u root -p'YourStrongPass123!' -e "SHOW VARIABLES LIKE 'log_bin';" >> /var/log/iot-setup.log 2>&1
mysql -u root -p'YourStrongPass123!' -e "SHOW VARIABLES LIKE 'bind_address';" >> /var/log/iot-setup.log 2>&1
mysql -u root -p'YourStrongPass123!' -e "SHOW VARIABLES LIKE 'binlog_format';" >> /var/log/iot-setup.log 2>&1
echo "=== Setup log complete ===" >> /var/log/iot-setup.log
```

6. Click **Launch instance**

> ⚠️ Wait **3–4 minutes** for the User Data script to finish. Do NOT connect to it yet. Wait for the status to show **Running** AND **Status checks: 2/2 passed** before proceeding.

> 📋 After the instance is running: **EC2 → Instances → select `mysql-server-ec2`** → copy the **Private IPv4 address** (e.g., `10.0.1.45`). You will need this in Phase 2 (Secrets Manager) and Phase 5 (DMS).

---

### Step 1.3 — Launch the Bastion Host EC2

The Bastion Host gives you a manual SQL terminal inside the VPC. It has no public IP and no SSH port — it is accessed only via AWS SSM Session Manager.

1. Go to **EC2 → Launch instances**
2. Fill in:
   - **Name:** `bastion-host-ec2`
   - **AMI:** Amazon Linux 2023 AMI
   - **Instance type:** `t2.micro`
   - **Key pair:** "Proceed without a key pair"
3. **Network settings → Edit:**
   - VPC: `iot-migration-vpc`
   - Subnet: select **`private-subnet-1`** (same subnet as the MySQL EC2 — both EC2s share the single private subnet as shown in the architecture diagram)
   - Auto-assign public IP: **Disable**
   - Firewall: **Select existing security group** → choose `bastion-sg`
4. **Advanced details:**
   - IAM instance profile: `ec2-ssm-role`
5. Click **Launch instance**

> 💡 No User Data needed for the Bastion Host. Its only job is providing a terminal inside the VPC.

---

### Step 1.4 — Verify SSM Session Manager Access

> ⚠️ **Do not skip this step.** If SSM does not work, you cannot access either EC2 instance and cannot verify MySQL — blocking everything from Phase 5 onward.

1. Go to **AWS Systems Manager → Fleet Manager → Managed nodes**
2. Wait until both `mysql-server-ec2` and `bastion-host-ec2` appear with **SSM Agent ping status: Online**
   - Typically takes **2–5 minutes** after instance launch
   - If an instance doesn't appear after 5 minutes: go to EC2 → select the instance → **Actions → Security → Modify IAM role** → attach `ec2-ssm-role`

---

### Step 1.5 — Verify MySQL Setup via Bastion Host

1. **EC2 → Instances → select `bastion-host-ec2` → Connect → "Session Manager" tab → Connect**
   - A browser-based terminal opens. This is the Bastion Host.
2. In the terminal, install the MySQL client:

```bash
sudo dnf install -y mariadb105
```

3. Connect to the MySQL EC2 (replace `10.0.x.x` with the actual private IP of `mysql-server-ec2`):

```bash
mysql -h 10.0.x.x -u iot_user -p'IotUserPass456!' iot_database
```

4. Run these verification queries:

```sql
-- Confirm the table was created
SHOW TABLES;

-- Confirm the column structure is correct
DESCRIBE iot_readings;

-- These 3 values MUST match the expected results in the table below
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'bind_address';
SHOW VARIABLES LIKE 'binlog_format';

EXIT;
```

**Expected results:**

| Variable | Expected Value | If Wrong... |
|----------|---------------|-------------|
| `log_bin` | `ON` | DMS CDC won't work. Connect to `mysql-server-ec2` via SSM → check `/var/log/iot-setup.log` → run the binlog config block manually |
| `bind_address` | `0.0.0.0` | Lambda and DMS can't connect. Run: `sudo sed -i '/^\[mysqld\]/a bind-address = 0.0.0.0' /etc/my.cnf.d/mariadb-server.cnf && sudo systemctl restart mariadb` |
| `binlog_format` | `ROW` | DMS won't replicate changes. Add the binlog block manually to `/etc/my.cnf.d/mariadb-server.cnf` and restart mariadb |

> ✅ If all 3 values are correct and `SHOW TABLES` returns `iot_readings` — MySQL is ready. Proceed to Phase 2.

---

## Phase 2 — AWS Secrets Manager

**Goal:** Store MySQL credentials in a secure vault so Lambda can retrieve them at runtime — no passwords hardcoded anywhere.

**Time estimate:** 5 minutes

> ⚠️ **This must be done BEFORE creating Lambda.** Lambda reads the secret name from an environment variable. If the secret doesn't exist when Lambda runs, it fails with `ResourceNotFoundException`.

> 📋 You need the **Private IPv4 address of `mysql-server-ec2`** for this step. Get it from EC2 → Instances → select `mysql-server-ec2` → Private IPv4 address.

---

### Step 2.1 — Store MySQL Credentials

1. Go to **Secrets Manager → Store a new secret**
2. **Secret type:** "Other type of secret"
3. Add exactly these 4 key/value pairs. The key names must match exactly — they are read by the Lambda code:

| Key | Value |
|-----|-------|
| `host` | Private IPv4 of `mysql-server-ec2` (e.g., `10.0.1.45`) |
| `username` | `iot_user` |
| `password` | `IotUserPass456!` |
| `dbname` | `iot_database` |

4. Click **Next**
5. **Secret name:** `mysql/iot-db-credentials`
   > ⚠️ This exact name must match the `SECRET_NAME` environment variable set in Lambda (Phase 3, Step 3.6). One wrong character causes Lambda to fail.
6. **Description:** `MySQL credentials for IoT database on EC2`
7. **Automatic rotation:** Disable
8. Click **Next → Next → Store**
9. Open the secret → copy the **Secret ARN** (you need it for Lambda's IAM policy)

---

## Phase 3 — Lambda Function + DynamoDB Setup

**Goal:** Create the Lambda function that processes IoT records, create the DynamoDB table for enriched metrics, and attach the PyMySQL layer you built in the Prerequisites.

**Time estimate:** 20–25 minutes

> 💡 **How this works in the architecture:** Kinesis Firehose does NOT write to MySQL directly. Firehose calls Lambda as a "processor" for each batch of records. Lambda processes each record (INSERTs into MySQL only), then returns the record to Firehose. Firehose then delivers all records to the S3 backup bucket. Both the MySQL write and the S3 backup happen for every single IoT message. DynamoDB is written by AWS Glue in Phase 6 — after the migration layer runs.

---

### Step 3.1 — Upload the PyMySQL Lambda Layer

You built `pymysql-layer.zip` in the Prerequisites. Upload it now.

1. Go to **Lambda → Layers → Create layer**
2. **Name:** `pymysql-layer`
3. Click **Upload** → select `pymysql-layer.zip` from your Desktop
4. **Compatible runtimes:** select **Python 3.11**
5. Click **Create**
6. After creation, copy the **Layer ARN** — you attach it to the function in Step 3.7.

---

### Step 3.2 — Create the Lambda Function

1. Go to **Lambda → Create function**
2. Select **"Author from scratch"**
3. Fill in:
   - **Function name:** `lambda-mysql-writer`
   - **Runtime:** Python 3.11
   - **Architecture:** x86_64
   - **Execution role:** "Create a new role with basic Lambda permissions"
4. Click **Create function**

---

### Step 3.3 — Set Timeout and Memory

> ⚠️ The default Lambda timeout is 3 seconds. Lambda functions inside a VPC have extra network cold-start overhead. At 3 seconds, the first invocation ALWAYS times out. Change this now.

1. **Configuration → General configuration → Edit**
2. **Memory:** 256 MB
3. **Timeout:** 1 min 0 sec (60 seconds)
4. Click **Save**

---

### Step 3.4 — Connect Lambda to the VPC

Lambda must be inside the same VPC as the MySQL EC2 to reach it on port 3306.

1. **Configuration → VPC → Edit**
2. **VPC:** `iot-migration-vpc`
3. **Subnets:** select `private-subnet-1`
   > 💡 Lambda is placed in `private-subnet-1` — the same subnet as the MySQL EC2 it writes to. `private-subnet-2` is only used for RDS/DMS subnet group requirements.
4. **Security groups:** `lambda-sg`
5. Click **Save**

> ⚠️ After saving, AWS creates a network interface for Lambda inside your VPC. You will see "Pending" status — wait until it shows "Active" (30–60 seconds) before continuing.

---

### Step 3.5 — Attach Additional IAM Permissions to Lambda's Role

1. **Configuration → Permissions → click the role name link** (opens IAM in a new tab)
2. Attach the VPC execution policy:
   - **Add permissions → Attach policies**
   - Search and check: `AWSLambdaVPCAccessExecutionRole` — required for Lambda to work inside a VPC
   - Click **Add permissions**
3. Now add a minimal inline policy for Secrets Manager (do NOT use `SecretsManagerReadWrite` — it is over-privileged and grants write/delete access to every secret in your account):
   - **Add permissions → Create inline policy**
   - Click the **JSON** tab and paste:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "secretsmanager:GetSecretValue",
      "Resource": "arn:aws:secretsmanager:[your-region]:[your-account-id]:secret:mysql/iot-db-credentials-*"
    }
  ]
}
```

   > ⚠️ Replace `[your-region]` and `[your-account-id]` with your actual values. The trailing `-*` is required because Secrets Manager appends a random suffix to the ARN after the secret name.
   - **Policy name:** `lambda-secrets-read-only`
   - Click **Create policy**

> 💡 Lambda does NOT need DynamoDB permissions. DynamoDB is written by AWS Glue (Phase 6), not by Lambda.

---

### Step 3.6 — Add Environment Variable

1. **Configuration → Environment variables → Edit → Add environment variable**
2. **Key:** `SECRET_NAME` | **Value:** `mysql/iot-db-credentials`
   > ⚠️ Must match the secret name in Phase 2 exactly — including the slash.
3. Click **Save**

---

### Step 3.7 — Attach the PyMySQL Layer

1. In the Lambda function page → scroll down to **Layers** → click **Add a layer**
2. Select **Custom layers**
3. Choose `pymysql-layer` → select the version number (usually `1`)
4. Click **Add**

---

### Step 3.8 — Add the Lambda Function Code

1. **Code tab** → click `lambda_function.py`
2. Select ALL existing code and delete it
3. Paste the entire code below:

```python
import json
import boto3
import pymysql
import base64
import os
import logging

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ─────────────────────────────────────────────────────────────────────
# MODULE-LEVEL GLOBALS
# These are created once when Lambda's container starts ("cold start")
# and reused on every subsequent invocation ("warm start").
#
# Why reuse the DB connection?
# MySQL on a t2.micro has a max_connections limit of ~66.
# If Lambda created a new connection on every invocation, it would
# exhaust MySQL's connection pool very quickly. Reusing one connection
# per container avoids this.
# ─────────────────────────────────────────────────────────────────────

_db_connection = None  # Reused across warm invocations


def get_db_credentials(secret_name):
    """
    Retrieve MySQL credentials from AWS Secrets Manager.
    Called once per cold start — credentials are cached in the connection.
    """
    client = boto3.client('secretsmanager')
    response = client.get_secret_value(SecretId=secret_name)
    return json.loads(response['SecretString'])


def get_connection(credentials):
    """
    Return the existing MySQL connection if still open, or create a new one.
    This pattern is called "connection pooling" — it prevents opening a new
    TCP connection on every Lambda invocation.
    """
    global _db_connection
    try:
        if _db_connection is not None and _db_connection.open:
            _db_connection.ping(reconnect=False)
            return _db_connection
    except Exception:
        pass  # connection is stale — fall through to create a new one

    _db_connection = pymysql.connect(
        host=credentials['host'],
        user=credentials['username'],
        password=credentials['password'],
        database=credentials['dbname'],
        port=3306,
        connect_timeout=10,
        autocommit=False
    )
    logger.info("New MySQL connection established")
    return _db_connection


def lambda_handler(event, context):
    """
    Entry point — Kinesis Firehose calls this function.

    How Firehose processor works:
    1. Firehose batches up IoT records (up to 60 seconds or 1MB)
    2. Firehose calls this Lambda with a batch (event['records'])
    3. Lambda processes each record (INSERT into MySQL only)
    4. Lambda returns EACH record with result='Ok' or result='ProcessingFailed'
    5. Firehose delivers ALL records (both Ok and Failed) to the S3 backup bucket

    This means every IoT message ends up in BOTH MySQL AND S3 backup.
    That is the DRP (Disaster Recovery Plan) strategy shown in the architecture.

    NOTE: DynamoDB is NOT written here. DynamoDB is written by AWS Glue
    in Phase 6, after the migration layer (DMS → S3 Raw → Glue) has run.
    """
    secret_name = os.environ.get('SECRET_NAME', 'mysql/iot-db-credentials')
    credentials = get_db_credentials(secret_name)
    connection = get_connection(credentials)

    output_records = []

    try:
        with connection.cursor() as cursor:
            for record in event['records']:
                # Firehose encodes every record payload as base64
                payload = base64.b64decode(record['data']).decode('utf-8')

                try:
                    data = json.loads(payload)

                    # INSERT the IoT reading into MySQL
                    sql = """
                        INSERT INTO iot_readings
                            (device_id, temperature, humidity, timestamp_utc)
                        VALUES (%s, %s, %s, %s)
                    """
                    cursor.execute(sql, (
                        data.get('device_id'),
                        data.get('temperature'),
                        data.get('humidity'),
                        data.get('timestamp')
                    ))

                    logger.info(f"Inserted record for device {data.get('device_id')}")

                    # Return 'Ok' — Firehose delivers this record to S3
                    output_records.append({
                        'recordId': record['recordId'],
                        'result': 'Ok',
                        'data': record['data']
                    })

                except json.JSONDecodeError as je:
                    logger.error(f"JSON decode error: {je} | payload: {payload[:200]}")
                    output_records.append({
                        'recordId': record['recordId'],
                        'result': 'ProcessingFailed',
                        'data': record['data']
                    })

                except Exception as e:
                    logger.error(f"Record processing error: {e}")
                    output_records.append({
                        'recordId': record['recordId'],
                        'result': 'ProcessingFailed',
                        'data': record['data']
                    })

            # Commit once per batch — NOT inside the per-record loop.
            # Committing per-record is very slow (one fsync per message) and
            # exhausts MySQL's connection threads quickly on a t2/t3.micro.
            connection.commit()

    except Exception as outer_err:
        # Connection-level failure: mark all records failed and force reconnect
        logger.error(f"Connection-level error: {outer_err}")
        global _db_connection
        _db_connection = None  # will reconnect on next invocation
        for record in event['records']:
            output_records.append({
                'recordId': record['recordId'],
                'result': 'ProcessingFailed',
                'data': record['data']
            })

    return {'records': output_records}
```

4. Click **Deploy**

---

### Step 3.9 — Create DynamoDB Table (Do This NOW)

> ⚠️ **Create the DynamoDB table HERE, before Phase 6 (Glue).** AWS Glue writes enriched metrics to DynamoDB after processing. If the table doesn't exist when the Glue job runs in Phase 6, the Glue job will fail.
>
> The table name `iot-metrics-table` is hard-coded in the Glue script in Phase 6. Use this exact name.

> 💡 **Why DynamoDB instead of Timestream?** Amazon Timestream for LiveAnalytics was closed to new AWS accounts on June 20, 2025. DynamoDB is the replacement for this project — it is fully serverless, has a generous free tier (25 GB storage + 200 million requests/month), and requires zero server management.

1. Go to **DynamoDB → Tables → Create table**
2. Fill in:
   - **Table name:** `iot-metrics-table`
   - **Partition key:** `device_id` → type: **String**
   - **Sort key:** `timestamp_utc` → type: **String**
3. **Table settings:** select **"Customize settings"**
4. **Read/write capacity mode:** select **On-demand**
   > 💡 On-demand mode charges only for what you use — no minimum cost. For this project it will cost essentially nothing. Provisioned mode requires you to pre-reserve capacity and charges even when idle.
5. Leave all other settings as default
6. Click **Create table**
7. Wait until the table status shows **Active** (takes about 30 seconds)

> ✅ DynamoDB table is ready. The AWS Glue job in Phase 6 will write enriched sensor metrics here after processing the S3 raw data.

---

## Phase 4 — IoT Core + Kinesis Firehose

**Goal:** Create the simulated IoT sensor device, set up the Kinesis Firehose delivery stream, and wire everything together with an IoT Rule. Then send a test message to verify the full ingestion path.

**Time estimate:** 20–25 minutes

> 💡 At this point: Lambda exists (Phase 3), Secrets Manager exists (Phase 2), DynamoDB table exists (Step 3.9). Everything this phase needs is already set up.

---

### Step 4.1 — Create the IoT Policy (Do This FIRST)

> ⚠️ **Create the policy BEFORE creating the Thing.** The Thing creation wizard will ask you to attach a policy. If the policy doesn't exist, you'd have to open a new tab mid-wizard, which is confusing.

1. Go to **IoT Core → Security → Policies → Create policy**
2. **Policy name:** `iot-sensor-policy`
3. Click **JSON** (switch from Builder to JSON mode)
4. Paste this policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "iot:Connect",
      "Resource": "arn:aws:iot:[your-region]:[your-account-id]:client/iot-sensor-device-01"
    },
    {
      "Effect": "Allow",
      "Action": [
        "iot:Publish",
        "iot:Receive"
      ],
      "Resource": "arn:aws:iot:[your-region]:[your-account-id]:topic/iot/sensors/*"
    },
    {
      "Effect": "Allow",
      "Action": "iot:Subscribe",
      "Resource": "arn:aws:iot:[your-region]:[your-account-id]:topicfilter/iot/sensors/*"
    }
  ]
}
```

> ⚠️ Replace `[your-region]` and `[your-account-id]` with your actual values before pasting. This policy scopes the certificate to only the specific device client ID and the `iot/sensors/*` topic tree — preventing any leaked certificate from publishing to arbitrary topics in your account.

5. Click **Create**

---

### Step 4.2 — Create the IoT Thing + Certificate

1. Go to **IoT Core → All devices → Things → Create things**
2. Select **"Create single thing"** → **Next**
3. **Thing name:** `iot-sensor-device-01` → **Next**
   > ⚠️ You cannot rename a Thing after creation.
4. **Configure certificate:** "Auto-generate a new certificate (recommended)" → **Next**
5. **Attach policies:** check `iot-sensor-policy` → **Create thing**
6. A download dialog appears. **Download ALL 4 files immediately:**

| File | What It Is |
|------|-----------|
| Device certificate (`.pem.crt`) | Identifies this device to AWS IoT |
| Public key (`.pem.key`) | The device's public key |
| Private key (`.pem.key`) | The device's private key — NEVER share this |
| Amazon Root CA 1 (`AmazonRootCA1.pem`) | AWS's certificate authority |

   > 🚨 **One-time download.** Once you close this dialog, you can NEVER download the private key again. If you miss it — delete the certificate and the Thing, and redo Step 4.2 from the beginning.
7. Click **Done**
8. Go to **IoT Core → Security → Certificates** → find the new certificate → confirm its status is **Active**
   - If it shows **Inactive**: click the certificate → **Actions → Activate**

---

### Step 4.3 — Create the S3 Backup Bucket

This is the "DRP Strategy" backup bucket shown in the architecture diagram. Firehose delivers all records here after Lambda processes them.

1. Go to **S3 → Create bucket**
2. **Bucket name:** `iot-backup-bucket-[YOUR-ACCOUNT-ID]`
   - Replace `[YOUR-ACCOUNT-ID]` with your 12-digit AWS Account ID (visible in the top-right corner of the AWS Console)
3. **Region:** same as all other resources
4. **Block all public access:** Enabled (leave the checkbox checked)
5. **Versioning:** Enable
6. Click **Create bucket**

---

### Step 4.4 — Create the Kinesis Firehose Delivery Stream

> 💡 Firehose's role: (1) call Lambda to process each record batch → Lambda inserts into MySQL; (2) deliver all records to S3 backup. Firehose does NOT write to MySQL directly — that is Lambda's job.

1. Go to **Kinesis → Firehose → Create Firehose stream**
2. **Source:** Direct PUT
3. **Destination:** Amazon S3
4. **Firehose stream name:** `iot-sensor-delivery-stream`
5. Under **"Transform source records with AWS Lambda":**
   - Toggle: **Enabled**
   - Lambda function: `lambda-mysql-writer`
   - Buffer size: **1 MB** | Buffer interval: **60 seconds**
6. Under **Destination settings:**
   - S3 bucket: `iot-backup-bucket-[YOUR-ACCOUNT-ID]`
   - S3 prefix: `firehose-backup/`
   - Buffer size: **5 MB** | Buffer interval: **300 seconds**
7. Click **Create Firehose stream**

---

### Step 4.5 — Create the IoT Rule

The IoT Rule tells AWS IoT Core to forward all MQTT messages to the Firehose stream.

1. Go to **IoT Core → Message routing → Rules → Create rule**
2. **Rule name:** `iot_to_firehose_rule` → **Next**
3. **SQL statement:**
   ```sql
   SELECT * FROM 'iot/sensors/#'
   ```
   → **Next**
4. **Rule action:** select "Kinesis Data Firehose stream"
5. **Stream name:** `iot-sensor-delivery-stream`
6. **Separator:** `\n` (newline)
   > ⚠️ The `\n` separator is critical. Without it, Firehose treats the entire buffer as one record instead of splitting messages correctly. Lambda would fail to parse it.
7. **IAM Role:** "Create new role" → name it `iot-firehose-role` → **Create**
8. Click **Next → Create rule**

---

### Step 4.6 — Send Test Messages + Verify

> 💡 This simulates your IoT sensors. There is no data in the pipeline until you publish messages here.

1. Go to **IoT Core → MQTT test client**
2. Click **"Publish to a topic"** tab
3. **Topic name:** `iot/sensors/device01`
4. **Payload** — paste this JSON:

```json
{
  "device_id": "sensor-001",
  "temperature": 23.5,
  "humidity": 60.2,
  "timestamp": "2024-01-15 10:30:00"
}
```

5. Click **Publish**

6. **Wait 90 seconds** before checking anything.
   > ⚠️ Firehose buffers records for up to 60 seconds before calling Lambda. The CloudWatch log group does not exist until Lambda's first invocation completes. Checking immediately gives you a false "not found" result.

7. Go to **CloudWatch → Log groups → `/aws/lambda/lambda-mysql-writer`**
   - If not visible: wait 30 more seconds and refresh
   - Click the latest log stream
   - Look for: **`Inserted record for device sensor-001`**
   - If you see MySQL connection errors: check `lambda-sg` outbound rules and that the MySQL EC2 is running.
   > 💡 Lambda no longer writes to DynamoDB — DynamoDB is populated by AWS Glue in Phase 6. You will NOT see a "DynamoDB write" log line here, and that is correct.

8. Verify in MySQL — connect to the Bastion Host via SSM (as in Step 1.5), then:

```sql
SELECT * FROM iot_readings ORDER BY created_at DESC LIMIT 5;
```

> ✅ If you see the row in MySQL with the correct `device_id`, `temperature`, and `humidity` — the path **IoT Core → Firehose → Lambda → MySQL** is working. Proceed to Phase 5.

---

## Phase 5 — AWS DMS Migration

**Goal:** Migrate data from EC2 MySQL (the simulated on-premise database) to both AWS RDS MySQL (cloud replica) and S3 Raw Bucket (data lake), with continuous CDC replication for ongoing changes.

**Time estimate:** 30–40 minutes + 5–7 minutes for RDS to become available

---

### Step 5.1 — Create the DMS IAM Role for S3 Access

DMS needs permission to write to S3 (for the MySQL → S3 raw bucket task).

1. Go to **IAM → Roles → Create role**
2. **Trusted entity:** AWS service → search for and select **DMS** → click **DMS**
3. **Permissions:** `AmazonS3FullAccess`
4. **Role name:** `dms-s3-role`
5. Click **Create role**
6. Open the role → copy the **Role ARN** (needed in Step 5.4 section D)

---

### Step 5.2 — Create S3 Buckets (Raw + Enriched)

Create both S3 data lake buckets now — Raw for DMS output, Enriched for Glue output.

**Bucket 1 — Raw (DMS output):**
1. **S3 → Create bucket**
2. **Name:** `iot-raw-data-bucket-[YOUR-ACCOUNT-ID]`
3. Region: same | Block all public access: **Enabled** | Versioning: **Enable**
4. Click **Create bucket**
5. Open the bucket → **Create folder** → name: `dms-output`

**Bucket 2 — Enriched (Glue output):**
1. **S3 → Create bucket**
2. **Name:** `iot-enriched-data-bucket-[YOUR-ACCOUNT-ID]`
3. Same settings → **Create bucket**
4. Open the bucket → **Create folder** → name: `enriched`

---

### Step 5.3 — Create the Target RDS MySQL Instance

> 🚨 **Read this entire step before touching anything in the console.** The RDS creation form has many default settings that will either put your database in the wrong place or cost you hundreds of dollars per month. Every dangerous default is flagged below.

---

#### 5.3.1 — Choose the correct creation method

When you click **"Create database"** in the RDS console, AWS shows a dropdown with **three options**:

| Option | What it does | Use it? |
|--------|-------------|---------|
| **Express configuration** | AWS picks almost everything — engine, VPC, instance size. You lose control over all network settings. | ❌ Do NOT use — puts RDS in the default VPC, DMS cannot reach it |
| **Full configuration** | You configure every setting manually. Only option that lets you place RDS inside your private VPC. | ✅ **Use this one** |
| **Restore from S3** | Restores from an existing database dump file in S3. | ❌ Not needed here |

Click **Full configuration** and continue below.

---

#### 5.3.2 — Engine options

> 🚨 **AWS defaults to Aurora (PostgreSQL Compatible) — this is wrong.** Aurora is a completely different, much more expensive engine. You must change this.

The engine selection grid shows 8 options. Click exactly this one:

- **Engine type:** ✅ **MySQL** (the dolphin icon, third option in the top row)
  - Do NOT select: Aurora (MySQL Compatible) — Aurora has no Free tier, costs ~$50+/month minimum
  - Do NOT select: Aurora (PostgreSQL Compatible) — wrong engine entirely, pre-selected by default
  - Do NOT select: MariaDB — your EC2 runs MariaDB but DMS migrates to MySQL, not MariaDB

After selecting MySQL, AWS shows **"Hide filters"** with two toggles — leave both **off**:
- "Show only versions that support the Multi-AZ DB cluster" → **off**
- "Show only versions that support Amazon RDS Optimized Writes" → **off**
  > 💡 These filters hide older 8.0.x versions. Turning them off lets you see all available versions including the latest stable 8.0.x patch.

- **Engine version:** `MySQL 8.0.46` (or the latest 8.0.x shown in the dropdown)
  > ⚠️ Do NOT select MySQL 9.x. The `iot_user` grants and DMS configuration in this guide are written for MySQL 8.0.

---

#### 5.3.3 — Choose a database creation method (second prompt on the same page)

After selecting MySQL, AWS shows another creation method choice:

- Select: **Standard create** ✅
  > 💡 "Easy create" hides the VPC, subnet, and security group settings — you would end up in the default VPC again.

---

#### 5.3.4 — Templates and Availability

> 🚨 **AWS defaults to "Production" — this enables Multi-AZ, large instance classes, and costs ~$200–$500/month.**

**Templates**
- Select: **Dev/Test** ✅
  > 💡 "Free tier" may not appear for MySQL in all regions or accounts. **Dev/Test** is the correct alternative — it gives you access to `db.t3.micro` (Burstable classes) and lets you manually set Single-AZ deployment. It costs ~$14–15/month for `db.t3.micro`, which is acceptable for this project.
  > ⚠️ Do NOT select **Production** — it defaults to Multi-AZ with large `r`-class or `m`-class instances costing $200–$500/month.

**Availability and durability** (appears after selecting Dev/Test)

AWS shows three deployment options with diagrams:

| Option | What it creates | Cost | Use it? |
|--------|----------------|------|---------|
| Multi-AZ DB cluster (3 instances) | 1 primary + 2 readable standbys across 3 AZs | Very expensive | ❌ No |
| Multi-AZ DB instance deployment (2 instances) | 1 primary + 1 standby in separate AZs | ~2× cost | ❌ No |
| **Single-AZ DB instance deployment (1 instance)** | 1 primary instance, no standby | Cheapest | ✅ **Select this** |

- Select: **Single-AZ DB instance deployment (1 instance)** ✅
  > 💡 This project does not need high availability or failover — it is a learning exercise. Single-AZ is sufficient and keeps cost at ~$14/month.

---

#### 5.3.5 — Settings

- **DB instance identifier:** `rds-iot-mysql`
- **Master username:** `admin`
- **Credentials management:** select **Self managed** ← important
  > ⚠️ AWS defaults to "Managed in AWS Secrets Manager" which creates a second secret and charges extra. You already have your own Secrets Manager secret for Lambda. Select **Self managed** to set a plain password.
- **Master password:** `RdsAdmin789!`
- **Confirm password:** `RdsAdmin789!`

> 📝 Write this password down — you will enter it manually when creating the DMS target endpoint in Step 5.4.

---

#### 5.3.6 — Instance configuration

- **DB instance class:** under **"Burstable classes (includes t classes)"** → select `db.t3.micro`
  > 💡 With Dev/Test template you must manually select the class type. Click **"Burstable classes (includes t classes)"** radio button, then confirm `db.t3.micro` appears in the instance type dropdown.
  > ⚠️ If you see `db.r7g.large`, `db.m6g.large`, or any `r`- or `m`-class instance — change to Burstable classes and pick `db.t3.micro`. Those larger classes cost $100–$200+/month.

---

#### 5.3.7 — Storage

- **Storage type:** gp2
- **Allocated storage:** 20 GB
- **Enable storage autoscaling:** ❌ **Uncheck this**
  > 💡 Storage autoscaling silently expands your disk when it fills up, which increases your bill permanently. Disable it for a learning project.

---

#### 5.3.8 — Connectivity

Every setting in this section is wrong by default. Change all of them:

- **Compute resource:** Don't connect to an EC2 compute resource ✅ (leave as-is)
- **Network type:** IPv4 ✅ (leave as-is)
- **Virtual private cloud (VPC):** change from **Default VPC** → select **`sql-migration-vpc`**
  > 🚨 This is the most critical setting. If RDS is in the default VPC, DMS cannot reach it. There is no fix after creation — VPC cannot be changed once the instance exists.
- **DB subnet group:** select **"Create new DB Subnet Group"** from the dropdown
  > 💡 AWS will auto-create the subnet group using the subnets from `sql-migration-vpc`. Both `private-1-sql-migration` (us-east-1a) and `private-2-sql-migration` (us-east-1b) will be included — this satisfies AWS's hard requirement that subnet groups span at least 2 Availability Zones.
- **Public access:** **No** ✅
- **VPC security group (firewall):**
  - Click **"Choose existing"**
  - Remove the `default` security group (click the ✕ next to it)
  - Select `rds-sg`
  > ⚠️ The `default` security group has no inbound rules that allow DMS to connect on port 3306. If you leave it, all DMS endpoint connection tests will fail.
- **Availability Zone:** `us-east-1a`
- **RDS Proxy:** ❌ leave unchecked (costs extra, not needed)
- **Certificate authority:** leave as default (`rds-ca-rsa2048-g1`)
- **Additional configuration → Database port:** `3306` ✅ (leave as-is)

---

#### 5.3.9 — Database authentication

- Select: **Password authentication** ✅ (leave as-is)
- Leave IAM database authentication and Kerberos authentication unchecked

---

#### 5.3.10 — Monitoring

> 🚨 **AWS defaults to "Database Insights — Advanced" with Enhanced Monitoring enabled. These cost extra. Disable them.**

- **Database Insights:** select **Database Insights — Standard** ✅ (not Advanced)
  > 💡 Advanced retains 15 months of performance history and costs extra via CloudWatch. Standard retains 7 days and is sufficient for this project.
- **Enhanced Monitoring:** ❌ uncheck "Enable Enhanced Monitoring"
  > 💡 Enhanced Monitoring costs extra for OS-level metrics (CPU threads, processes). Not needed for this project.
- **Log exports:** leave all unchecked (Audit log, Error log, General log, Slow query log) — enabling these publishes to CloudWatch Logs which adds cost

---

#### 5.3.11 — Additional configuration (scroll down — easy to miss entirely)

Click the **"Additional configuration"** section header to expand it:

**Database options**
- **Initial database name:** `iot_database`
  > ⚠️ If you leave this blank, RDS creates the instance with no database schema inside it. DMS will fail immediately because there is no target database to write into.
- **DB parameter group:** `default.mysql8.0` ✅ (leave as-is)
- **Option group:** `default:mysql-8-0` ✅ (leave as-is)

**Encryption**
- **Enable encryption:** ✅ leave checked (on by default)
- **AWS KMS key:** `(default) aws/rds` ✅ (leave as-is)
  > 💡 Default RDS encryption at rest is free — no reason to disable it.

**Backup**
- **Enable automated backups:** ✅ Yes (leave checked)
- **Backup retention period:** 1 day
  > ⚠️ Automated backups MUST be on for DMS CDC (Change Data Capture) to work. DMS reads the MySQL binary log on RDS — that only exists when automated backups are enabled.
- **Backup window:** No preference ✅ (leave as-is)
- **Backup replication:** ❌ leave unchecked (cross-region backup costs extra)

**Maintenance**
- **Enable auto minor version upgrade:** ✅ leave checked (harmless, keeps MySQL patched)
- **Maintenance window:** No preference ✅ (leave as-is)

**Deletion protection**
- **Enable deletion protection:** ❌ leave unchecked
  > 💡 Leaving this off means you can delete the instance during cleanup in Phase 10 without an extra step.

---

#### 5.3.12 — Estimated monthly cost check (bottom of page)

> 🚨 **Before clicking Create database, scroll to the very bottom of the page and check the "Estimated monthly costs" section.**

With the correct configuration you should see approximately:

| Line item | Expected |
|-----------|---------|
| DB instance (`db.t3.micro`) | ~$12.41 USD |
| Storage (20 GB gp2) | ~$2.30 USD |
| **Total** | **~$14.71 USD** |

> - ✅ Correct: **~$14–15/month** — this is the expected cost for `db.t3.micro` MySQL Single-AZ with Dev/Test template
> - ❌ Wrong: if you see **$200+/month** — Production template or an `r`/`m`-class instance is still selected. Scroll back up and fix before proceeding.

Once the estimated cost shows ~$14.71 → click **Create database** (orange button, bottom right).

> ⚠️ **Wait until Status shows "Available"** — takes 3–7 minutes. Do NOT proceed to Step 5.4 until Available. While waiting, click into the instance and copy the **Endpoint hostname** — it looks like `rds-iot-mysql.xxxxxxxx.us-east-1.rds.amazonaws.com`. You will need this exact string for the DMS target endpoint in Step 5.4.

---

### Step 5.4 — Configure DMS: Replication Instance, Endpoints, and Tasks

#### A. Create DMS Replication Instance

> 💡 The DMS replication instance creation form has several sections. Work through them top to bottom exactly as listed below.

**Step A.1 — Create the subnet group FIRST (before opening the replication instance form)**

The replication instance form does not let you create a new subnet group inline — you must create it separately first, otherwise you will be forced to use the `default` subnet group which points to the wrong VPC.

1. Go to **DMS → Subnet groups → Create subnet group**
2. Fill in:
   - **Name:** `dms-subnet-group`
   - **Description:** `DMS private subnet group for sql-migration-vpc`
   - **VPC:** `sql-migration-vpc`
   - **Add subnets:** select both `private-1-sql-migration` (us-east-1a) AND `private-2-sql-migration` (us-east-1b)
   > 💡 DMS requires a subnet group spanning at least 2 Availability Zones — same hard AWS requirement as RDS.
3. Click **Create subnet group**

---

**Step A.2 — Create the replication instance**

1. Go to **DMS → Replication instances → Create replication instance**
2. **Settings section:**
   - **Name:** `dms-replication-instance`
   - **Descriptive ARN:** leave blank
   - **Description:** leave blank

3. **Instance configuration section:**
   - **Instance class:** `dms.t3.small`
     > 💡 `dms.t3.micro` no longer appears in the dropdown for new instances — AWS ended support for it on August 3, 2026 and removed it from new instance creation. `dms.t3.small` is now the smallest available option. It costs ~$0.05/hour (~$36/month) — **delete it immediately after Phase 5 is complete** to avoid ongoing charges.
     > ⚠️ Do NOT select `dms.t3.medium` — it costs approximately double with no benefit for this small dataset.
   - **Include previous-generation instance classes:** leave off
   - **Allocated storage (GiB):** `50`
   - **Engine version:** `3.5.4` (or the latest shown — leave as default)
   - **Include Beta DMS versions:** leave off
   - **High Availability:** `Dev or test workload (Single-AZ)`
     > ⚠️ Do NOT select Multi-AZ — it doubles the cost.

4. **Connectivity and security section:**
   - **Network type:** IPv4
   - **Virtual private cloud (VPC) for IPv4:** `sql-migration-vpc`
   - **Replication subnet group:** select `dms-subnet-group` ← the one you just created in Step A.1
     > ⚠️ If you see `default-vpc-...` here, you skipped Step A.1. Do not proceed — go back and create `dms-subnet-group` first. Using the default subnet group places DMS outside your private network and all endpoint connection tests will fail.
   - **Public accessible:** ❌ leave unchecked

5. **Advanced settings section** (click to expand):
   - **Availability zone:** `us-east-1a`
   - **VPC security groups:** select `dms-sg`
     > ⚠️ You must expand Advanced settings to set the security group. If you skip this, DMS will use the default security group which has no outbound rules to reach your EC2 MySQL or RDS on port 3306.
   - **AWS KMS key:** `aws/dms` (default — leave as-is)

6. **Maintenance section:**
   - **Maintenance window:** leave as default (any day/time)
   - **Automatic version upgrade:** Yes (leave as-is)

7. **Kerberos authentication — optional section:**
   - Leave **all fields empty** — Kerberos is not used in this architecture

8. Click **Create replication instance** — wait ~5 minutes for **Status: Available**

#### B. Create Source Endpoint (EC2 MySQL)

1. **DMS → Endpoints → Create endpoint**
2. **Endpoint type section:**
   - Select: **Source endpoint**
   - "Select RDS DB instance": ❌ leave unchecked — your source is EC2, not RDS

3. **Endpoint configuration section:**
   - **Endpoint identifier:** `source-mysql-ec2`
   - **Descriptive ARN:** leave blank
   - **Source engine:** `MySQL`
   - **Access to endpoint database:** select **"Provide access information manually"**
     > ⚠️ Do NOT select "AWS Secrets Manager" — that adds unnecessary complexity. Manual is simpler and works fine here.
   - **Server name:** the **private IPv4 address** of `mysql-server-ec2`
     > 🚨 This must be the **IP address**, NOT the instance name (e.g. `10.0.1.28`, not `mysql-server-ec2`). DMS cannot resolve EC2 instance names. Find the IP in: EC2 → Instances → `mysql-server-ec2` → **Private IPv4 address**
   - **Port:** `3306`
   - **Username:** `iot_user`
   - **Password:** `IotUserPass456!`
   - **Secure Socket Layer (SSL) mode:** `none`
     > ⚠️ Must be `none` — your EC2 MySQL has no SSL certificate configured. If you leave it as `verify-full` (the default), the connection test will fail with an SSL handshake error even though the network path is correct.
   - **CA certificate:** leave blank (only needed when SSL is enabled)

4. **Endpoint settings section:**
   - Leave as Wizard (default) — no custom settings needed for the source

5. **KMS key section:**
   - Leave as `(default) aws/dms`

6. **Tags section:** leave empty

7. **Test endpoint connection — optional section:**
   - **Replication instance:** select `dms-replication-instance`
   - Click **Run test**
   - Wait for **Status: Successful** before proceeding
   > ⚠️ Note: AWS shows a banner saying "Connection testing for AWS DMS Serverless endpoints cannot be performed through this interface." This refers to DMS Serverless only — your standard replication instance CAN be tested here. Ignore the banner and click Run test.
   > If the test fails → most common causes: wrong IP address in Server name, SSL mode not set to `none`, or `mysql-ec2-sg` missing inbound port 3306 from `dms-sg`.

8. Click **Create endpoint**

---

#### C. Create Target Endpoint 1 — RDS MySQL

1. **DMS → Endpoints → Create endpoint**
2. **Endpoint type section:**
   - Select: **Target endpoint**
   - "Select RDS DB instance": ✅ **check this box** → select `rds-iot-mysql` from the dropdown
     > 💡 Checking this box auto-fills the Server name with the full RDS endpoint hostname. This is easier and less error-prone than typing the endpoint manually.

3. **Endpoint configuration section** (auto-filled after selecting RDS instance):
   - **Endpoint identifier:** `target-rds-mysql`
   - **Descriptive ARN:** leave blank
   - **Target engine:** `MySQL` (auto-filled)
   - **Access to endpoint database:** select **"Provide access information manually"**
   - **Server name:** auto-filled with the full RDS endpoint hostname
     (e.g. `rds-iot-mysql.xxxxxxxx.us-east-1.rds.amazonaws.com`) ✅ — confirm it shows the full `.rds.amazonaws.com` hostname, NOT just `rds-iot-mysql`
   - **Port:** `3306` (auto-filled)
   - **Username:** `admin`
   - **Password:** `RdsAdmin789!`
   - **Secure Socket Layer (SSL) mode:** `none`
     > ⚠️ Same as the source endpoint — must be `none`. RDS MySQL in a private VPC does not require SSL for internal DMS connections. `verify-full` will cause the connection test to fail.
   - **CA certificate:** leave blank

4. **Endpoint settings section:** leave as Wizard default — no custom settings needed

5. **KMS key:** leave as `(default) aws/dms`

6. **Tags:** leave empty

7. **Test endpoint connection — optional section:**
   - **Replication instance:** `dms-replication-instance`
   - Click **Run test** → wait for **Status: Successful**
   > If the test fails → most common causes: SSL mode not `none`, `rds-sg` missing inbound 3306 from `dms-sg`, or wrong password.

8. Click **Create endpoint**

---

#### D. Create Target Endpoint 2 — S3 Raw Bucket

1. **DMS → Endpoints → Create endpoint**
2. **Endpoint type section:**
   - Select: **Target endpoint**
   - "Select RDS DB instance": ❌ leave unchecked

3. **Endpoint configuration section:**
   - **Endpoint identifier:** `target-s3-raw`
   - **Descriptive ARN:** leave blank
   - **Target engine:** `Amazon S3`
   > 💡 When you select Amazon S3 as the engine, a banner may appear: "Important: Configure VPC endpoint when using private network." This is a reminder to use the S3 Gateway VPC Endpoint — which you already created in Phase 0. No action needed here.

4. **Amazon S3 bucket section:**
   - Select: **"Use an existing S3 bucket"**
   - **Amazon S3 bucket name:** `iot-raw-data-bucket-[YOUR-ACCOUNT-ID]`
     > 💡 Click Browse S3 to find your bucket easily without typing the account ID

5. **IAM role for S3 bucket section:**
   - Select: **"Create and use a new IAM role"** if `dms-s3-role` doesn't exist yet
   - OR select **"Use an existing IAM role"** → choose `dms-s3-role` if you created it already
   - **IAM role name:** `dms-s3-role`
     > 💡 If you let DMS create the role automatically, note the generated ARN — it will be displayed after creation.

6. **Endpoint settings section:**
   - Leave **empty** — do NOT add `addColumnHeader` here
     > ⚠️ `addColumnHeader` is NOT a valid endpoint setting for the S3 engine in DMS 3.5.x. Adding it here causes the error: *"The endpoint setting 'addColumnHeader' for endpoint engine 's3' is not valid."* This setting must be configured on the **migration task** instead (Step G below).

7. **Tags:** leave empty

8. **Test endpoint connection — optional section:**
   - **Replication instance:** `dms-replication-instance`
   - Click **Run test** → wait for **Status: Successful**
   > If the test fails → most common cause: S3 Gateway VPC Endpoint not attached to `private-rt`, or `dms-s3-role` missing S3 write permissions.

9. Click **Create endpoint**

#### E. Test All 3 Endpoints — MANDATORY GATE (Do Not Skip)

> 🚨 **Do NOT create any migration tasks until all 3 endpoints show "Successful".** Creating a task against a failing endpoint wastes time — the task will immediately error out. Fix every endpoint test first.

Test each endpoint one at a time:

**Test 1 — Source endpoint:**
1. DMS → Endpoints → click `source-mysql-ec2`
2. Click **Connections** tab → **Test connections** button
3. Select replication instance: `dms-replication-instance`
4. Click **Run test** → wait for result

**Test 2 — RDS target endpoint:**
1. DMS → Endpoints → click `target-rds-mysql`
2. Click **Connections** tab → **Test connections** button
3. Select replication instance: `dms-replication-instance`
4. Click **Run test** → wait for result

**Test 3 — S3 target endpoint:**
1. DMS → Endpoints → click `target-s3-raw`
2. Click **Connections** tab → **Test connections** button
3. Select replication instance: `dms-replication-instance`
4. Click **Run test** → wait for result

**Expected results:**

| Endpoint | Expected status | If it fails |
|---|---|---|
| `source-mysql-ec2` | ✅ Successful | Wrong IP address, SSL not `none`, or `mysql-ec2-sg` missing inbound 3306 from `dms-sg` |
| `target-rds-mysql` | ✅ Successful | Wrong RDS hostname, SSL not `none`, wrong password, or `rds-sg` missing inbound 3306 from `dms-sg` |
| `target-s3-raw` | ✅ Successful | `dms-sg` missing HTTPS 443 egress to S3 prefix list `pl-63a5400a` — fix with the CloudShell command in the `dms-sg` setup section |

> 💡 AWS shows a blue banner: *"Connection testing for AWS DMS Serverless endpoints cannot be performed through this interface."* This is about DMS Serverless only — ignore it. Your standard provisioned replication instance CAN be tested here.

> ⚠️ **S3 endpoint specifically:** The most common cause of `target-s3-raw` test failure is a missing egress rule in `dms-sg`. Run this in CloudShell to fix it:
> ```bash
> # First get your dms-sg ID
> aws ec2 describe-security-groups \
>   --filters "Name=group-name,Values=dms-sg" \
>   --query 'SecurityGroups[*].[GroupId,GroupName]' \
>   --output table --region us-east-1
>
> # Then add the S3 prefix list egress rule
> aws ec2 authorize-security-group-egress \
>   --group-id <YOUR-DMS-SG-ID> \
>   --ip-permissions IpProtocol=tcp,FromPort=443,ToPort=443,PrefixListIds='[{PrefixListId=pl-63a5400a}]' \
>   --region us-east-1
> ```
> Re-test after running this.

**✅ All 3 Successful → proceed to Step F**

#### F. Create Migration Task 1 — EC2 MySQL → RDS MySQL

> ✅ **Only proceed here if all 3 endpoint tests passed in Step E.**

1. **DMS → Database migration tasks → Create task**
2. Fill in:
   - **Task identifier:** `iot-full-load-cdc`
   - **Replication instance:** `dms-replication-instance`
   - **Source endpoint:** `source-mysql-ec2`
   - **Target endpoint:** `target-rds-mysql`
   - **Migration type:** "Migrate existing data and replicate ongoing changes"
3. **Table mappings → Add new selection rule:**
   - Schema: `iot_database` | Table name: `%` | Action: **Include**
4. **Task settings:**
   - Target table preparation mode: **"Drop tables on target"**
   > ⚠️ Required for first run. RDS was just created — the `iot_readings` table doesn't exist there yet. "Do nothing" would cause DMS to try INSERTs into a non-existent table and silently load 0 rows.
   > 🚨 **If you re-run this task later:** "Drop tables on target" will **wipe all existing data in RDS** and reload from scratch. This is intentional for a fresh migration, but be aware of it if you have data you want to keep.
5. **Premigration assessment:** ❌ **Turn this OFF — leave unchecked**
   > 💡 **Why skip premigration assessment?** You already confirmed all 3 endpoints are reachable in Step E. The premigration assessment framework in DMS 3.5.x has a known issue where it reports "Run error" even when individual checks pass — caused by the assessment tool failing to write its report to S3 fast enough. This creates a confusing loop of errors that blocks the task from starting. Since you have already verified: ✅ endpoints connect, ✅ binary log enabled, ✅ `net_read_timeout=3600`, ✅ `max_statement_time=0` — there is nothing the premigration assessment would tell you that you don't already know. Skip it.
6. **Start migration task:** Select **"Automatically on create"**
   > 💡 With premigration assessment off, you can start the task immediately on creation.
7. Click **Create task**

The task will start automatically. Click the **Table statistics** tab — within 1–2 minutes you should see:

| Schema | Table | Load state | Total rows |
|---|---|---|---|
| iot_database | iot_readings | ✅ Table completed | (your row count) |

Once you see "Table completed" and "replication ongoing" in the task summary → **Task 1 is done. Proceed to Task 2 (Step G).**

---

#### F.1 — Premigration Assessment Reference (Optional — Skip if you followed Step F above)

> 💡 This section is kept as reference only. If you followed Step F above with premigration assessment turned OFF, skip this entire section and go straight to Step G.
>
> If you chose to enable premigration assessment anyway, here is how to interpret the results:

| Result | Meaning | Action |
|--------|---------|--------|
| ✅ Passed | Check succeeded | Nothing |
| ⬜ Skipped | Not applicable to your config | Nothing |
| ⚠️ Warning | Non-blocking — migration will still work | Read message, usually safe to ignore |
| ❌ Failed | Must fix before migration starts | Fix required — see below |
| 🔴 Error | DMS could not run the check | Fix required — see below |

**Common failures and fixes:**

**❌ Failed — "Validate if the timeout values are appropriate" (net_read_timeout, net_write_timeout)**

DMS needs higher MySQL timeout values or connections will drop mid-migration. Fix by connecting to EC2 MySQL via SSM and running:

```sql
SET GLOBAL net_read_timeout = 3600;
SET GLOBAL net_write_timeout = 3600;
SET GLOBAL wait_timeout = 3600;
SET GLOBAL interactive_timeout = 3600;
```

> 💡 `SET GLOBAL` takes effect immediately but is **lost on restart** — it only changes the value in memory. To make it permanent you must also edit the MariaDB config file. Both steps are needed: `SET GLOBAL` fixes it now for the running DMS task, and the config file edit ensures it survives any future EC2 or MariaDB restart.

To make permanent — **from the SSM terminal on `mysql-server-ec2`**:

**Step 1 — Check the actual config location:**
```bash
sudo cat /etc/my.cnf
```
On Amazon Linux 2 with MariaDB, `/etc/my.cnf` contains only `!includedir /etc/my.cnf.d` — the actual `[mysqld]` config lives in a separate file inside that directory. The real config file is:
```bash
sudo cat /etc/my.cnf.d/mariadb-server.cnf
```
You will see your `server-id`, `log_bin`, `binlog_format` settings from Phase 1 here.

**Step 2 — Open the correct config file:**
```bash
sudo nano /etc/my.cnf.d/mariadb-server.cnf
```

**Step 3 — Find the existing `[mysqld]` section** and add all 5 lines at the end of it:
```
net_read_timeout = 3600
net_write_timeout = 3600
wait_timeout = 3600
interactive_timeout = 3600
max_statement_time = 0
```

> ⚠️ Add these lines **inside the existing `[mysqld]` block** — do NOT add a second `[mysqld]` header.
> ⚠️ Edit `/etc/my.cnf.d/mariadb-server.cnf`, NOT `/etc/my.cnf` — the main file has no `[mysqld]` section and any edits there will be ignored.

**Step 4 — Save and exit:** press `Ctrl+X` → `Y` → `Enter`

**Step 5 — Restart MariaDB:**
```bash
sudo systemctl restart mariadb
sudo systemctl status mariadb
```
Status must show `active (running)`.

**Step 6 — Verify values loaded:**
```bash
mysql -u root -e "SHOW VARIABLES LIKE 'net_read_timeout'; SHOW VARIABLES LIKE 'net_write_timeout'; SHOW VARIABLES LIKE 'wait_timeout'; SHOW VARIABLES LIKE 'max_statement_time';"
```
Should show `3600`, `3600`, `3600`, `0`.

> ⚠️ **MariaDB vs MySQL variable names:** This EC2 instance runs **MariaDB 10.5**, not MySQL 8.0. The correct variable is `max_statement_time` (MariaDB). Do NOT use `max_execution_time` — that is MySQL 8.0 only and will crash MariaDB on startup.

**🔴 Error — "Validate max_statement_time database parameter"**

DMS tries to query `max_statement_time` but could not read it correctly from MariaDB 10.5. Fix by running in EC2 MySQL via SSM:

```sql
SET GLOBAL max_statement_time = 0;
```

> 💡 `0` means no statement time limit — DMS long-running queries during full load won't be killed.
> ⚠️ Use `max_statement_time` — this is the correct MariaDB variable. Do NOT use `max_execution_time` — that is a MySQL 8.0-only variable that MariaDB does not recognize and will cause MariaDB to crash on startup with `[ERROR] unknown variable 'max_execution_time=0'`.
> 💡 If you are fixing this alongside the timeout failure above, add `max_statement_time = 0` to the same `/etc/my.cnf.d/mariadb-server.cnf` file in the same nano session — no need to restart twice.

**⚠️ Warning — "Secondary constraints and indexes need to be created post migration"**

This is non-blocking. It means your source table has foreign keys or non-primary indexes. DMS recommends creating those on the target RDS after migration completes. Safe to ignore for this project.

**After fixing Failed/Error items:**
1. Come back to the task → **Premigration assessments** tab → click **Re-run assessment**
2. Wait for all critical items to pass
3. Then click **Actions → Restart/Resume** to start the actual data migration

#### G. Create Migration Task 2 — EC2 MySQL → S3 Raw Bucket

> ✅ **Only proceed here after Task 1 (`iot-full-load-cdc`) shows "Load completed, replication ongoing".**

1. **DMS → Database migration tasks → Create task**
2. Fill in:
   - **Task identifier:** `iot-to-s3-raw`
   - **Replication instance:** `dms-replication-instance`
   - **Source endpoint:** `source-mysql-ec2`
   - **Target endpoint:** `target-s3-raw`
   - **Task type:** **"Migrate and replicate"** (Full load + CDC)
     > ⚠️ Do NOT select "Migrate only" — that does a one-time load and stops. New rows inserted by Lambda/IoT after the initial load would never reach S3.
3. **Table mappings → Add new selection rule:**
   - Schema: `iot_database` | Table name: `%` | Action: **Include**
4. **Task settings → switch to JSON editor** (top Settings section only — leave Table mappings as Wizard):
   - Find the `"TargetMetadata"` block and add `"addColumnHeader": true` inside it:
   ```json
   "TargetMetadata": {
       "TargetSchema": "",
       "SupportLobs": true,
       "FullLobMode": false,
       "LimitedSizeLobMode": true,
       "LobMaxSize": 32,
       "addColumnHeader": true
   }
   ```
   > ⚠️ This is critical — without it, DMS writes CSV files with no column headers. The Glue ETL script in Phase 6 depends on these headers to identify columns. Without them all values will be null or misaligned.
   > ⚠️ `addColumnHeader` is a **task-level** setting in DMS 3.5.x — NOT valid as an endpoint setting.
5. **Premigration assessment:** ❌ **Turn this OFF — leave unchecked**
   > 💡 DMS cannot run premigration assessments against S3 targets — it always fails with "An internal error occurred." You already confirmed S3 connectivity in Step E.
6. **Start migration task:** Select **"Automatically on create"**
7. Click **Create task**

> ⚠️ **"Start task" confirmation popup:** DMS shows a red warning: *"Test connection for replication instance dms-replication-instance and endpoint target-s3-raw should be successful for starting the replication task."* This warning appears even after a successful endpoint test — it is a known DMS UI behavior. Click **Start** to proceed.

Click **Table statistics** tab after creation — within 1–2 minutes you should see `iot_readings` with **Table completed**. Then verify CSV files appeared in **S3 → `iot-raw-data-bucket-[YOUR-ACCOUNT-ID]` → `dms-output/`**.

---

### Step 5.5 — Verify DMS Tasks

> ⚠️ Never skip this verification. Running Glue on an empty S3 bucket causes hours of confusing errors. Confirm data landed before proceeding.

1. **DMS → Database migration tasks → `iot-full-load-cdc` → Table statistics tab**
   - You should see `iot_readings` with **Full load rows > 0**

2. Verify RDS data — connect to RDS via Bastion Host (SSM terminal on `bastion-host-ec2`):

```bash
mysql -h <rds-endpoint-hostname> -u admin -p'RdsAdmin789!' iot_database
```

```sql
SELECT COUNT(*) AS row_count FROM iot_readings;
-- Should return the same number as MySQL on EC2
EXIT;
```

3. Verify S3 files:
   - **S3 → `iot-raw-data-bucket-[YOUR-ACCOUNT-ID]` → `dms-output/`**
   - You should see a CSV file (e.g., `iot_database/iot_readings/LOAD00000001.csv`)
   - Download it → open it → **line 1 must be a header row** with column names
   - If line 1 is data (not headers): the `addColumnHeader` setting was missed → fix it in the endpoint, drop and recreate the task

---

## Phase 6 — AWS Glue ETL (Apache Spark)

**Goal:** Transform the raw S3 CSV data (from DMS) into enriched, partitioned Parquet format — ready for Athena queries.

**Time estimate:** 20–25 minutes + 3–6 minutes for the Glue job to run

> ⚠️ **DMS Task 2 (`iot-to-s3-raw`) must show at least "Full load complete" before running this phase.** If there are no CSV files in S3 Raw, the Glue job will crash with `RuntimeError: No data in raw S3 path`.

---

### Step 6.1 — Create the Glue IAM Role

1. Go to **IAM → Roles → Create role**
2. **Trusted entity:** AWS service → Use case: **Glue**
3. **Permissions:** attach all three of these:
   - `AWSGlueServiceRole` — core Glue permissions
   - `AmazonS3FullAccess` — read from Raw bucket, write to Enriched bucket
   - `AmazonDynamoDBFullAccess` — write enriched metrics to DynamoDB
4. **Role name:** `AWSGlueServiceRole-iot`
5. Click **Create role**

> 💡 Glue needs DynamoDB access because the Glue job is the service that writes enriched records to DynamoDB — not Lambda.

---

### Step 6.2 — Create Glue Data Catalog Database

1. Go to **AWS Glue → Data Catalog → Databases → Add database**
2. **Name:** `iot_data_catalog`
3. Click **Create database**

---

### Step 6.3 — Create and Run the Raw Bucket Crawler

The Glue Crawler scans the S3 Raw bucket and automatically detects the CSV schema.

1. **Glue → Crawlers → Create crawler**
2. **Name:** `iot-raw-crawler` → **Next**
3. **Data source:** S3
   > ⚠️ Must be S3. Do not select JDBC or DynamoDB.
4. **S3 path:** `s3://iot-raw-data-bucket-[YOUR-ACCOUNT-ID]/dms-output/iot_database/iot_readings/` → **Next**
   > 💡 DMS creates `schema/table/` subfolders automatically. The path is `dms-output/iot_database/iot_readings/` — not just `dms-output/`. Using the parent folder causes the crawler to include the folder names as partition columns which breaks the schema.
5. **IAM role:** `AWSGlueServiceRole-iot` → **Next**
6. **Target database:** `iot_data_catalog` | **Table name prefix:** `raw_` → **Next → Create**
7. Select the crawler → **Run crawler** — wait until status shows **Succeeded**
8. Go to **Data Catalog → Tables** — find the table. Note its full name.

> ⚠️ If the table is named `raw_dms-output` (with a hyphen), Athena queries will fail. Rename it: click the table → **Actions → Edit table** → change name to `raw_iot_readings`.

---

### Step 6.4 — Create and Run the Glue ETL Job

1. **Glue → ETL jobs → Create job**
2. Select **"Script editor"** → Engine: **Spark** → **Start fresh** → **Create**
3. Configure the job:
   - **Job name:** `iot-raw-to-enriched`
   - **IAM role:** `AWSGlueServiceRole-iot`
   - **Glue version:** Glue 4.0
   - **Python version:** Python 3
   - **Worker type:** G.1X | **Number of workers:** 2
4. **Replace ALL code** in the script editor with this:

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType,
    DoubleType, TimestampType
)
from datetime import datetime
import boto3
import json

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# ─────────────────────────────────────────────────────────────────────
# CONFIGURATION — Replace [YOUR-ACCOUNT-ID] with your 12-digit AWS Account ID
# ─────────────────────────────────────────────────────────────────────
RAW_BUCKET       = "s3://iot-raw-data-bucket-[YOUR-ACCOUNT-ID]/dms-output/iot_database/iot_readings/"
ENRICHED_BUCKET  = "s3://iot-enriched-data-bucket-[YOUR-ACCOUNT-ID]/enriched/"
DYNAMODB_TABLE   = "iot-metrics-table"   # Must match Step 3.9

# ─────────────────────────────────────────────────────────────────────
# SCHEMA DEFINITION
# We define the schema explicitly rather than letting Spark infer it.
# Why? DMS outputs CSV strings like "23.50" for decimal columns.
# DoubleType correctly casts these. DecimalType silently returns null
# for CSV string inputs — causing all temperature/humidity values to
# disappear from the output.
# ─────────────────────────────────────────────────────────────────────
schema = StructType([
    StructField("id",            IntegerType(),   True),
    StructField("device_id",     StringType(),    False),
    StructField("temperature",   DoubleType(),    True),
    StructField("humidity",      DoubleType(),    True),
    StructField("timestamp_utc", TimestampType(), True),
    StructField("created_at",    TimestampType(), True),
])

# ─────────────────────────────────────────────────────────────────────
# READ RAW CSV DATA FROM S3
# "header=true" because DMS was configured with addColumnHeader=true
# ─────────────────────────────────────────────────────────────────────
raw_df = (
    spark.read
    .option("header", "true")
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .schema(schema)
    .csv(RAW_BUCKET)
)

raw_count = raw_df.count()
print(f"Raw records read from S3: {raw_count}")

if raw_count == 0:
    raise RuntimeError(
        "No data in raw S3 path. "
        "Ensure DMS Task 2 (iot-to-s3-raw) completed its full load first. "
        f"Check: {RAW_BUCKET}"
    )

# ─────────────────────────────────────────────────────────────────────
# ENRICHMENT TRANSFORMATIONS
# Added columns:
#   ingestion_date  — date portion of timestamp_utc (used for partitioning)
#   ingestion_hour  — hour of the reading (useful for hourly aggregations)
#   temp_category   — cold / normal / hot based on temperature value
#   humidity_status — dry / normal / humid based on humidity value
#   processed_at    — when this Glue job ran (for lineage tracking)
# Plus deduplication and null filtering.
# ─────────────────────────────────────────────────────────────────────
enriched_df = (
    raw_df
    .withColumn("ingestion_date",
        F.to_date(F.col("timestamp_utc")))
    .withColumn("ingestion_hour",
        F.hour(F.col("timestamp_utc")))
    .withColumn("temp_category",
        F.when(F.col("temperature") < 15, "cold")
         .when(F.col("temperature") < 25, "normal")
         .otherwise("hot"))
    .withColumn("humidity_status",
        F.when(F.col("humidity") < 30, "dry")
         .when(F.col("humidity") < 70, "normal")
         .otherwise("humid"))
    .withColumn("processed_at",
        F.lit(datetime.utcnow().isoformat()))
    .dropDuplicates(["device_id", "timestamp_utc"])
    .filter(F.col("device_id").isNotNull())
    .filter(F.col("ingestion_date").isNotNull())
)

# ─────────────────────────────────────────────────────────────────────
# WRITE AS PARTITIONED PARQUET
# Parquet is a columnar format — much faster than CSV for Athena queries.
# Partitioning by date means Athena only reads the date partitions it needs.
# Output structure: enriched/ingestion_date=2024-01-15/part-0001.parquet
#
# partitionOverwriteMode=dynamic means only partitions present in THIS run
# are overwritten — existing partitions for other dates are preserved.
# Using plain mode("overwrite") would delete the entire enriched bucket
# on every run, destroying historical data.
# ─────────────────────────────────────────────────────────────────────
(
    enriched_df
    .repartition(4)
    .write
    .mode("overwrite")
    .option("partitionOverwriteMode", "dynamic")
    .partitionBy("ingestion_date")
    .parquet(ENRICHED_BUCKET)
)

enriched_count = enriched_df.count()
print(f"Enriched records written to {ENRICHED_BUCKET}: {enriched_count}")

# ─────────────────────────────────────────────────────────────────────
# WRITE ENRICHED METRICS TO DYNAMODB
# Glue writes a sample of enriched records to DynamoDB so they can be
# queried and visualized via CloudWatch or the AWS Console.
#
# DynamoDB table schema (defined in Step 3.9):
#   Partition key: device_id  (String)
#   Sort key:      timestamp_utc  (String)
#
# Each item stores: device_id, timestamp_utc, temperature, humidity,
# temp_category, humidity_status, ingestion_date, processed_at.
#
# We use DynamoDB's batch_writer which automatically handles batching
# in groups of 25 (the DynamoDB API limit per BatchWriteItem call).
# The 5000-row cap prevents excessive write costs on large datasets.
# Remove limit() for production workloads.
#
# IMPORTANT: Glue runs in AWS-managed compute OUTSIDE your VPC.
# DynamoDB is a fully public AWS service endpoint — no VPC Endpoint or
# special network config is needed. The IAM role (AmazonDynamoDBFullAccess)
# attached to the Glue job is all that is required.
# ─────────────────────────────────────────────────────────────────────

import boto3 as _boto3
REGION = _boto3.session.Session().region_name or "us-east-1"

dynamodb = boto3.resource('dynamodb', region_name=REGION)
table = dynamodb.Table(DYNAMODB_TABLE)

ddb_rows = (
    enriched_df
    .select(
        "device_id", "temperature", "humidity",
        "timestamp_utc", "temp_category", "humidity_status",
        "ingestion_date", "processed_at"
    )
    .filter(F.col("device_id").isNotNull())
    .filter(F.col("temperature").isNotNull())
    .filter(F.col("humidity").isNotNull())
    .limit(5000)
    .collect()
)

ddb_written = 0

# batch_writer automatically groups writes into batches of 25
with table.batch_writer() as batch:
    for row in ddb_rows:
        try:
            # DynamoDB requires all numeric values as Decimal, not float.
            # We store them as strings here to keep the Glue script simple
            # and avoid importing the Decimal module for a learning project.
            # In production, use Decimal(str(row['temperature'])) instead.
            batch.put_item(Item={
                'device_id':      str(row['device_id']),
                'timestamp_utc':  str(row['timestamp_utc']),
                'temperature':    str(row['temperature']),
                'humidity':       str(row['humidity']),
                'temp_category':  str(row['temp_category']),
                'humidity_status': str(row['humidity_status']),
                'ingestion_date': str(row['ingestion_date']),
                'processed_at':   str(row['processed_at']),
            })
            ddb_written += 1
        except Exception as item_err:
            print(f"DynamoDB item write warning (non-fatal): {item_err}")

print(f"DynamoDB records written: {ddb_written} rows to table '{DYNAMODB_TABLE}'")

job.commit()
```

> ⚠️ **Before saving:** find the two lines with `[YOUR-ACCOUNT-ID]` (`RAW_BUCKET` and `ENRICHED_BUCKET`) and replace them with your actual 12-digit AWS Account ID. The `RAW_BUCKET` path includes the full DMS subfolder path `dms-output/iot_database/iot_readings/` — DMS creates schema/table subfolders automatically. Using just `dms-output/` will cause Glue to read 0 rows. The `DYNAMODB_TABLE` value must match the table name you used in Step 3.9.

5. Click **Save** → **Run**

**Monitor the job:**
- **Glue → ETL jobs → `iot-raw-to-enriched` → Run history** → click the run → view CloudWatch logs
- Status must change to **Succeeded** (takes 3–6 minutes)
- Verify: **S3 → `iot-enriched-data-bucket` → `enriched/`** → you should see folders like `ingestion_date=2024-01-15/`

---

## Phase 7 — DynamoDB Verification + Grafana Visualization

> ✅ **DynamoDB was created in Phase 3 (Step 3.9).** It is populated by the **AWS Glue job** in Phase 6 — NOT by Lambda or MQTT messages. If DynamoDB shows 0 items, the fix is always to run the Glue job, not to send more IoT messages.

---

### Step 7.1 — Verify DynamoDB is Receiving Data

1. Go to **DynamoDB → Tables → `iot-metrics-table`**
2. Click **Explore table items** (top-right button)
3. Click **Run** (Scan, All attributes)

Expected result — items showing all enriched columns:

| device_id | timestamp_utc | temperature | humidity | temp_category | humidity_status | ingestion_date | processed_at |
|---|---|---|---|---|---|---|---|
| sensor-001 | 2024-01-15 10:30:00 | 23.5 | 60.2 | normal | normal | 2024-01-15 | 2026-06-07T... |
| sensor-666 | 2026-06-16 16:36:06 | 66.6 | 66.6 | hot | normal | 2026-06-16 | 2026-06-07T... |
| sensor-7777777 | 2027-07-17 17:37:07 | 77.7 | 77.7 | hot | humid | 2027-07-17 | 2026-06-07T... |

You can also verify via AWS CLI (from CloudShell):

```bash
aws dynamodb scan \
  --table-name iot-metrics-table \
  --max-items 5 \
  --region us-east-1
```

**Sample query by device:**
```bash
aws dynamodb query \
  --table-name iot-metrics-table \
  --key-condition-expression "device_id = :did" \
  --expression-attribute-values '{":did": {"S": "sensor-001"}}' \
  --region us-east-1
```

**Sample query by device + timestamp range:**
```bash
aws dynamodb query \
  --table-name iot-metrics-table \
  --key-condition-expression "device_id = :did AND timestamp_utc BETWEEN :t1 AND :t2" \
  --expression-attribute-values '{
      ":did": {"S": "sensor-001"},
      ":t1":  {"S": "2024-01-01 00:00:00"},
      ":t2":  {"S": "2024-12-31 23:59:59"}
  }' \
  --region us-east-1
```

> 💡 DynamoDB **Query** (using partition key `device_id`) is fast and cheap. DynamoDB **Scan** reads the entire table — avoid it in production with large datasets.

> ⚠️ If the table shows 0 items: (a) Glue job hasn't run — go run it now, or (b) Glue job failed — check Glue → Jobs → `iot-raw-to-enriched` → Runs tab for the error message.

---

### Step 7.2 — Visualize with Amazon Managed Grafana

**Grafana** is the visualization app in this architecture. It connects directly to DynamoDB and displays enriched sensor metrics — temperature trends, humidity over time, per-device comparisons — as live dashboards.

> 💡 Amazon Managed Grafana includes **1 free active editor user** — sufficient for this project. It integrates natively with DynamoDB via the Grafana DynamoDB data source plugin.

---

#### Step 7.2.1 — Enable IAM Identity Center (Required for Grafana)

Amazon Managed Grafana requires IAM Identity Center for authentication.

1. Go to **IAM Identity Center** (search in AWS console)
2. If not enabled → click **Enable**
3. **Region must be us-east-1** — Identity Center is region-specific
4. Wait until status shows **Enabled**

> ⚠️ If IAM Identity Center is already enabled in another region, you may need to use that region for Grafana. Both must be in the same region.

---

#### Step 7.2.2 — Create Amazon Managed Grafana Workspace

1. Go to **Amazon Managed Grafana → Create workspace**
2. Fill in:
   - **Workspace name:** `iot-grafana`
   - **Grafana version:** select the latest (e.g. 10.x)
3. Click **Next**
4. **Authentication:**
   - Select: **AWS IAM Identity Center** ✅
   - Click **Next**
5. **Permission type:** Service managed
6. **Data sources:** check **Amazon DynamoDB** ✅
   > 💡 Checking this auto-grants Grafana the IAM permissions to read from DynamoDB. No manual IAM policy needed.
7. Click **Next → Create workspace**
8. Wait ~2 minutes for status: **Active**

---

#### Step 7.2.3 — Assign Yourself as a Grafana User

1. In the Grafana workspace → click **Assign new user or group**
2. Select your IAM Identity Center user
3. Set role: **Admin** (so you can create dashboards)
4. Click **Assign**

---

#### Step 7.2.4 — Open Grafana and Add DynamoDB Data Source

1. Click **Launch Grafana** (opens the Grafana UI in a new tab)
2. Sign in with your IAM Identity Center credentials
3. Go to **Connections → Data sources → Add data source**
4. Search for **DynamoDB** → select it
5. Configure:
   - **Authentication provider:** AWS SDK Default
   - **Default region:** `us-east-1`
6. Click **Save & test** → should show **"Data source is working"** ✅

---

#### Step 7.2.5 — Create Your First Dashboard

1. Go to **Dashboards → New → New dashboard**
2. Click **Add visualization**
3. Select **DynamoDB** as the data source
4. In the query editor, switch to **Table** visualization type first to see raw data:

**Query to see all sensor readings:**
```json
{
  "operation": "scan",
  "table": "iot-metrics-table",
  "limit": 100
}
```

**Query to see readings for a specific device:**
```json
{
  "operation": "query",
  "table": "iot-metrics-table",
  "keyConditionExpression": "device_id = :did",
  "expressionAttributeValues": {
    ":did": { "S": "sensor-001" }
  }
}
```

5. For a **time-series temperature chart:**
   - Visualization type: **Time series**
   - X axis: `timestamp_utc`
   - Y axis: `temperature`
   - Group by: `device_id`

6. Click **Apply** → **Save dashboard**
   - **Dashboard name:** `IoT Sensor Metrics`

> 💡 DynamoDB stores `temperature` and `humidity` as strings (we wrote them as `str(value)` in the Glue script to avoid Decimal type issues). In Grafana, use a **field override** to convert them to numbers: Dashboard settings → Field overrides → Add override for `temperature` → Standard options → Unit → Temperature.

> 💡 For richer time-series analytics on the sensor data, use **Phase 8 (Athena + QuickSight)** which queries the enriched Parquet files directly — Athena is better suited for historical trend analysis across large datasets than DynamoDB.

---

#### Step 7.2.6 — Sample Panel Ideas

| Panel type | What to show | DynamoDB query approach |
|---|---|---|
| **Stat** | Total sensor readings | Scan with `Select: COUNT` |
| **Table** | All readings with all columns | Scan, limit 100 |
| **Time series** | Temperature over time per device | Query by `device_id`, plot `timestamp_utc` vs `temperature` |
| **Bar chart** | Count by `temp_category` | Scan, filter by `temp_category` |
| **Pie chart** | `humidity_status` distribution | Scan all, group by `humidity_status` |

---

## Phase 8 — Athena + QuickSight Analytics

**Goal:** Query the enriched Parquet data in S3 using standard SQL in Athena, then build visual BI dashboards in QuickSight.

**Time estimate:** 20–30 minutes

---

### Step 8.1 — Configure Amazon Athena

#### Set Up Athena Query Result Location

Athena must have an S3 location to store query results before it can run any query.

1. **Athena → Settings → Manage**
2. **Query result location:** `s3://iot-enriched-data-bucket-[YOUR-ACCOUNT-ID]/athena-results/`
3. Click **Save**

#### Create the Enriched Bucket Crawler

This crawler scans the enriched S3 bucket and builds the table schema in Glue Data Catalog that Athena will use.

1. **Glue → Crawlers → Create crawler**
2. **Name:** `iot-enriched-crawler` → **Next**
3. **Data source:** S3 | **Path:** `s3://iot-enriched-data-bucket-[YOUR-ACCOUNT-ID]/enriched/` → **Next**
4. **IAM role:** `AWSGlueServiceRole-iot` → **Next**
5. **Target database:** `iot_data_catalog` | **Table name prefix:** `enriched_` → **Next → Create**
6. **Run the crawler** — it auto-detects the Parquet schema including partition columns

#### Verify the Catalog Table Name

1. **Glue → Data Catalog → Tables**
2. Find the table starting with `enriched_` — note the exact full name
3. If the name is `enriched_enriched` — the queries below work as-is
4. If it's different — update the table name in the queries

#### Run Sample Athena Queries

1. Open **Athena → Query editor**
2. Set database to `iot_data_catalog`
3. Run these queries one at a time:

```sql
-- Query 1: Total record count
SELECT COUNT(*) AS total_records
FROM "iot_data_catalog"."enriched_enriched";
```

```sql
-- Query 2: Average temperature and humidity per device per day
SELECT
    device_id,
    ingestion_date,
    ROUND(AVG(CAST(temperature AS DOUBLE)), 2)  AS avg_temperature,
    ROUND(AVG(CAST(humidity    AS DOUBLE)), 2)  AS avg_humidity,
    COUNT(*)                                     AS reading_count
FROM "iot_data_catalog"."enriched_enriched"
GROUP BY device_id, ingestion_date
ORDER BY ingestion_date DESC, device_id;
```

```sql
-- Query 3: Hot readings in the last 7 days
-- NOTE: Athena uses Presto/Trino syntax — NOT MySQL syntax
-- Use: current_date - interval '7' day  (NOT DATE_ADD or DATE_SUB)
SELECT
    device_id,
    timestamp_utc,
    temperature,
    temp_category
FROM "iot_data_catalog"."enriched_enriched"
WHERE temp_category = 'hot'
  AND ingestion_date >= current_date - interval '7' day
ORDER BY CAST(temperature AS DOUBLE) DESC
LIMIT 100;
```

```sql
-- Query 4: Count readings by temperature category
SELECT
    temp_category,
    COUNT(*) AS count
FROM "iot_data_catalog"."enriched_enriched"
GROUP BY temp_category
ORDER BY count DESC;
```

```sql
-- Query 5: Hourly aggregation — peak hours by average temperature
SELECT
    ingestion_hour,
    ROUND(AVG(CAST(temperature AS DOUBLE)), 2) AS avg_temp,
    COUNT(*) AS reading_count
FROM "iot_data_catalog"."enriched_enriched"
GROUP BY ingestion_hour
ORDER BY avg_temp DESC;
```

> ⚠️ **Athena SQL is Presto/Trino — not MySQL.** If you copy MySQL queries directly, they will fail with parse errors. Common differences:
> - MySQL: `DATE_ADD(NOW(), INTERVAL -7 DAY)` → Athena: `current_date - interval '7' day`
> - MySQL: `LIMIT 10 OFFSET 20` → Athena: `OFFSET 20 LIMIT 10`
> - MySQL: `IF(condition, a, b)` → Athena: `CASE WHEN condition THEN a ELSE b END`

---

### Step 8.2 — Connect QuickSight and Build a Dashboard

#### Sign Up for QuickSight

1. Go to [quicksight.aws.amazon.com](https://quicksight.aws.amazon.com) → **Sign up for QuickSight**
2. **Edition:** Standard
3. **QuickSight account name:** any unique name (cannot be changed later)
4. **Notification email:** your email
5. **IAM Role:** "Use QuickSight-managed role (default)"
6. **Enable access to:** check **Amazon Athena** AND **Amazon S3**
7. **S3 buckets:** check `iot-enriched-data-bucket-[YOUR-ACCOUNT-ID]`
8. Click **Finish**

#### Verify S3 Permissions After Signup

> ⚠️ **Always do this step.** QuickSight signup does not always configure S3 permissions correctly. Without this, you get "Access denied" when importing the dataset.

1. **QuickSight → top-right profile icon → Manage QuickSight**
2. **Security & permissions → QuickSight access to AWS services → S3 → Manage**
3. Confirm both are checked:
   - `iot-enriched-data-bucket-[YOUR-ACCOUNT-ID]`
   - `iot-enriched-data-bucket-[YOUR-ACCOUNT-ID]/athena-results/`
4. If either is missing → check the box → **Update**

#### Create Dataset from Athena

1. **QuickSight → Datasets → New dataset → Athena**
2. **Data source name:** `iot-athena-source` | **Athena workgroup:** primary
3. Click **Create data source**
4. **Database:** `iot_data_catalog` | **Table:** `enriched_enriched`
5. Select **SPICE** (in-memory engine — faster queries) → click **Visualize**

#### Build Visualizations

Follow these steps to create 4 charts on one analysis:

| Chart Type | X-axis / Dimension | Value / Measure | Title |
|------------|-------------------|-----------------|-------|
| Line chart | `ingestion_date` | `temperature` (Average) | Temperature Over Time |
| Bar chart | `device_id` | `humidity` (Average) | Humidity by Device |
| KPI | — | `id` (Count) | Total Readings |
| Pie chart | `temp_category` | `id` (Count) | Temperature Categories |

When done: **Share → Publish dashboard** → name: `IoT Sensor Dashboard`

---

## Phase 9 — End-to-End Pipeline Verification

**Goal:** Send fresh IoT messages and confirm every service in the architecture processes them correctly, end-to-end.

---

### Step 9.1 — Send a Fresh Batch of Test Messages

1. **IoT Core → MQTT test client → Publish to a topic**
2. **Topic:** `iot/sensors/device01`
3. Publish these 3 messages one at a time:

```json
{"device_id": "sensor-001", "temperature": 27.3, "humidity": 55.1, "timestamp": "2024-01-16 09:00:00"}
```

```json
{"device_id": "sensor-002", "temperature": 12.1, "humidity": 80.5, "timestamp": "2024-01-16 09:01:00"}
```

```json
{"device_id": "sensor-001", "temperature": 35.8, "humidity": 30.2, "timestamp": "2024-01-16 09:02:00"}
```

---

### Step 9.2 — Verification Checklist

Work through each row in order. **Do not move to the next row until the current one passes.**

| # | Service | Where to Check | Expected Result | If It Fails |
|---|---------|---------------|-----------------|-------------|
| 1 | Lambda | CloudWatch → Log groups → `/aws/lambda/lambda-mysql-writer` → latest stream | `Inserted record for device sensor-001` | See timeout + VPC troubleshooting |
| 2 | MySQL on EC2 | Bastion Host SSM terminal: `SELECT COUNT(*) FROM iot_readings;` | Row count increased | Check Lambda logs for errors |
| 3 | S3 Backup | `iot-backup-bucket/firehose-backup/` | CSV file present | Check Firehose delivery stream metrics |
| 4 | DynamoDB | **DynamoDB → Tables → `iot-metrics-table` → Explore table items** | Items visible with temperature + humidity | **Run the Glue job** `iot-raw-to-enriched` — DynamoDB is populated by Glue, NOT by Lambda or MQTT messages. Sending more MQTT messages will not help. |
| 5 | DMS Task stats | DMS → `iot-to-s3-raw` → Table statistics | Full load rows > 0 | Test DMS endpoint connections again |
| 6 | S3 Raw bucket | `iot-raw-data-bucket/dms-output/` | CSV file; line 1 = headers | Fix `addColumnHeader` in DMS endpoint |
| 7 | Glue Job | Run `iot-raw-to-enriched` → Run history | Status: Succeeded | Check CloudWatch logs for the run |
| 8 | S3 Enriched | `iot-enriched-data-bucket/enriched/` | Folders: `ingestion_date=YYYY-MM-DD/` | Check Glue job CloudWatch logs |
| 9 | Athena | `SELECT COUNT(*) FROM "iot_data_catalog"."enriched_enriched"` | Number > 0 | Re-run `iot-enriched-crawler` first |
| 10 | QuickSight | Refresh SPICE dataset → view dashboard | Charts display data | Check QuickSight S3 permissions |

---

## Phase 10 — Cleanup & Cost Management

> 🚨 **AWS charges for idle resources.** DMS and RDS are the biggest cost drivers. Delete everything after testing using the order below. Deleting in the wrong order causes dependency errors (e.g., you can't delete a VPC while EC2 instances are still running in it).

### Delete All Resources in This Exact Order

| Step | Service | What to Do |
|------|---------|-----------|
| 1 | **QuickSight** | Delete datasets + analyses. If done: Profile icon → Manage QuickSight → Account settings → Delete account |
| 2 | **Amazon Managed Grafana** | Delete workspace `iot-grafana` (Actions → Delete) |
| 3 | **Athena** | Delete query result files from S3 (`athena-results/` folder) |
| 4 | **Glue** | Delete jobs → crawlers → databases (in that order) |
| 5 | **DMS** | Stop both tasks → wait for Stopped → Delete tasks → Delete endpoints → Delete replication instance → Delete subnet group |
| 6 | **DynamoDB** | Delete table `iot-metrics-table` (Actions → Delete table) |
| 7 | **RDS** | Delete instance — uncheck "Create final snapshot" to avoid ongoing storage cost |
| 8 | **S3** | Empty all 3 buckets → Delete all 3 buckets |
| 9 | **EC2** | Terminate both instances (`mysql-server-ec2` and `bastion-host-ec2`) |
| 10 | **Lambda** | Delete function (`lambda-mysql-writer`) → Delete layer (`pymysql-layer`) |
| 11 | **Kinesis Firehose** | Delete delivery stream (`iot-sensor-delivery-stream`) |
| 12 | **IoT Core** | Deactivate certificate → Delete certificate → Delete Thing → Delete rule → Delete policy |
| 13 | **Secrets Manager** | Delete secret (set recovery window to 7 days — the minimum) |
| 14 | **VPC Endpoints** | VPC → Endpoints → select all 7 → Actions → Delete VPC endpoints |
| 15 | **VPC** | Delete VPC (auto-removes subnets, route tables, and security groups) |
| 16 | **IAM Roles** | Delete: `ec2-ssm-role`, `AWSGlueServiceRole-iot`, `dms-s3-role`, `iot-firehose-role` |

---

## 🔧 Troubleshooting Guide

| Problem | Likely Cause | Exact Fix |
|---------|-------------|-----------|
| **Lambda times out on every invocation** | Default 3-second timeout too short for VPC cold start | Configuration → General configuration → Edit → Timeout → 1 min 0 sec |
| **Lambda still timing out after fix** | `lambda-sg` outbound rules missing | Confirm `lambda-sg` has: outbound TCP 3306 to `mysql-ec2-sg` AND outbound HTTPS 443 to `vpce-sg` |
| **`ModuleNotFoundError: No module named 'pymysql'`** | PyMySQL layer not attached | Lambda → Layers → Add layer → Custom layers → `pymysql-layer` |
| **Lambda: `ResourceNotFoundException` on Secrets Manager** | Secret name mismatch | Check `SECRET_NAME` env var equals exactly `mysql/iot-db-credentials` (no extra spaces or wrong slash) |
| **Lambda can't reach Secrets Manager** | Missing HTTPS outbound on `lambda-sg` or missing VPC Endpoint | Add outbound HTTPS 443 to `vpce-sg` on `lambda-sg`. Confirm Secrets Manager Interface Endpoint exists in VPC → Endpoints |
| **MySQL `bind_address` is `127.0.0.1`** | User Data `sed` targeted wrong file | SSM to `mysql-server-ec2`: `sudo sed -i '/^\[mysqld\]/a bind-address = 0.0.0.0' /etc/my.cnf.d/mariadb-server.cnf && sudo systemctl restart mariadb` |
| **`log_bin` is OFF** | User Data failed to add binlog config | SSM to `mysql-server-ec2`: `cat /var/log/iot-setup.log` to see what failed, then manually add the binlog block to `/etc/my.cnf.d/mariadb-server.cnf` and restart mariadb |
| **SSM Session Manager button greyed out** | EC2 not registered with SSM yet | Wait 3–5 min. Check Systems Manager → Fleet Manager. Confirm `ec2-ssm-role` is attached to the instance. |
| **DMS S3 endpoint test fails: "Failed to connect to database" (1020912)** | `dms-sg` missing HTTPS egress to S3 prefix list | Run in CloudShell: `aws ec2 authorize-security-group-egress --group-id <dms-sg-id> --ip-permissions IpProtocol=tcp,FromPort=443,ToPort=443,PrefixListIds='[{PrefixListId=pl-63a5400a}]' --region us-east-1` — then re-test the endpoint |
| **DMS premigration: "Timeout values" Failed** | `net_read_timeout`/`net_write_timeout` too low on EC2 MySQL | (1) SSM to EC2: run `SET GLOBAL net_read_timeout=3600; SET GLOBAL net_write_timeout=3600; SET GLOBAL wait_timeout=3600; SET GLOBAL interactive_timeout=3600;` (2) `sudo nano /etc/my.cnf.d/mariadb-server.cnf` → add all 4 values inside `[mysqld]` block → save → `sudo systemctl restart mariadb` → Re-run assessment |
| **DMS premigration: "max_statement_time" Error** | DMS queries wrong variable name for MySQL 8.0/MariaDB | (1) SSM to EC2: run `SET GLOBAL max_statement_time=0;` (2) `sudo nano /etc/my.cnf.d/mariadb-server.cnf` → add `max_statement_time=0` inside `[mysqld]` block → save → `sudo systemctl restart mariadb` → Re-run assessment |
| **DMS premigration assessment fails for S3 task** | S3 targets don't support premigration assessments in DMS 3.5.x | Edit `iot-to-s3-raw` task → Modify → disable premigration assessment → save |
| **DMS premigration: "Secondary indexes" Warning** | Non-primary indexes exist on source table | Non-blocking warning — safe to ignore. Indexes can be added to RDS manually after migration. |
| **DMS CDC not capturing changes** | Binary logging not enabled or missing grants | Bastion terminal: `SHOW VARIABLES LIKE 'log_bin';` must be `ON`. Run: `GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'iot_user'@'%'; FLUSH PRIVILEGES;` |
| **DMS S3 output has no column headers** | `addColumnHeader` not set on the migration task | Edit the `iot-to-s3-raw` task → Task settings → Target metadata → set "Add column header to CSV output" to true. Delete and recreate the task. Do NOT add it as an endpoint setting — it is invalid there in DMS 3.5.x. |
| **Glue job fails: "No such file or directory"** | DMS full load not complete | Wait for DMS Task 2 status: "Load complete". Check S3 Raw bucket for CSV files. |
| **Glue job: all temperature/humidity values are null** | Used `DecimalType` instead of `DoubleType` | The schema in the Glue script uses `DoubleType` — make sure you pasted the code exactly. |
| **Athena parse error on `DATE_ADD`** | MySQL syntax, not Presto/Trino | Replace with: `current_date - interval '7' day` |
| **Athena: table not found** | Crawler not run or wrong database | Re-run `iot-enriched-crawler`. In Athena, set database = `iot_data_catalog`. |
| **DynamoDB table shows 0 items** | Glue job not yet run — DynamoDB is populated by Glue, not by MQTT or Lambda | Run (or re-run) the Glue job `iot-raw-to-enriched`. Sending more MQTT messages will NOT help — Lambda does not write to DynamoDB. |
| **QuickSight: "Access denied" on dataset import** | S3 permissions not configured in QuickSight | Manage QuickSight → Security & permissions → S3 → Manage → check both bucket entries |
| **RDS connection refused from Bastion** | `rds-sg` missing inbound rule from `bastion-sg` | VPC → Security Groups → `rds-sg` → Inbound rules → Add: MySQL/Aurora port 3306 from `bastion-sg` |
| **DMS task shows 0 rows despite data in MySQL** | Target table preparation mode wrong | Edit task settings → Target table preparation: set to "Drop tables on target" → restart task |

---

## 📋 Quick Reference — All Resource Names

| Service | Resource Name | Key Setting |
|---------|--------------|-------------|
| VPC | `iot-migration-vpc` | CIDR: `10.0.0.0/16` — private subnets only |
| Subnet 1 | `private-subnet-1` | AZ: `[region]-a`, CIDR: `10.0.1.0/24` — Both EC2s + Lambda |
| Subnet 2 | `private-subnet-2` | AZ: `[region]-b`, CIDR: `10.0.2.0/24` — RDS/DMS subnet group only |
| Route Table | `private-rt` | Local route only + S3 Gateway Endpoint |
| VPC Endpoint | SSM | Interface type, `vpce-sg` |
| VPC Endpoint | SSM Messages | Interface type |
| VPC Endpoint | EC2 Messages | Interface type |
| VPC Endpoint | Secrets Manager | Interface type |
| VPC Endpoint | Kinesis Firehose | Interface type |
| VPC Endpoint | S3 | **Gateway type** — attached to `private-rt` |
| VPC Endpoint | CloudWatch Logs | Interface type |
| Security Group | `vpce-sg` | Inbound 443 from `10.0.0.0/16` |
| Security Group | `lambda-sg` | Outbound: 3306→`mysql-ec2-sg`, 443→`vpce-sg` |
| Security Group | `mysql-ec2-sg` | Inbound 3306 from: `lambda-sg`, `bastion-sg`, `dms-sg` |
| Security Group | `bastion-sg` | **No inbound rules** — SSM only |
| Security Group | `rds-sg` | Inbound 3306 from: `dms-sg`, `bastion-sg` |
| Security Group | `dms-sg` | Outbound: 3306→`mysql-ec2-sg`, 3306→`rds-sg`, 443→`vpce-sg`, 443→`pl-63a5400a` (S3 prefix list) |
| IAM Role | `ec2-ssm-role` | `AmazonSSMManagedInstanceCore` |
| EC2 | `mysql-server-ec2` | **t3.micro** (free-tier eligible, better than t2.micro), `private-subnet-1`, no public IP |
| EC2 | `bastion-host-ec2` | **t3.micro**, `private-subnet-1`, no public IP |
| Secrets Manager | `mysql/iot-db-credentials` | Keys: `host`, `username`, `password`, `dbname` |
| Lambda | `lambda-mysql-writer` | Python 3.11, 256 MB, 60s timeout, in VPC; IAM: `AWSLambdaVPCAccessExecutionRole` + inline `secretsmanager:GetSecretValue` only |
| Lambda Layer | `pymysql-layer` | Python 3.11 compatible |
| Lambda Env Var | `SECRET_NAME` | Value: `mysql/iot-db-credentials` |
| IoT Policy | `iot-sensor-policy` | Scoped to client `iot-sensor-device-01` and topic `iot/sensors/*` — NOT wildcard |
| IoT Thing | `iot-sensor-device-01` | MQTT topic: `iot/sensors/#` |
| IoT Rule | `iot_to_firehose_rule` | Routes to Firehose, separator: `\n` |
| Kinesis Firehose | `iot-sensor-delivery-stream` | 1 MB / 60s, Lambda processor |
| IAM Role (Firehose) | `iot-firehose-role` | Created by IoT Rule wizard |
| S3 Backup | `iot-backup-bucket-[ACCOUNT-ID]` | Firehose DRP destination |
| S3 Raw | `iot-raw-data-bucket-[ACCOUNT-ID]` | DMS output, folder: `dms-output/` |
| S3 Enriched | `iot-enriched-data-bucket-[ACCOUNT-ID]` | Glue Parquet, folder: `enriched/` |
| IAM Role (DMS) | `dms-s3-role` | `AmazonS3FullAccess` (scope to raw bucket `PutObject` only for production) |
| DMS Instance | `dms-replication-instance` | `dms.t3.small` (t3.micro no longer available for new instances), private subnet, `dms-sg` — **delete after Phase 5** |
| DMS Subnet Group | `dms-subnet-group` | `private-1-sql-migration` + `private-2-sql-migration` |
| DMS Source | `source-mysql-ec2` | EC2 private IP, port 3306, `iot_user`; grants: `REPLICATION SLAVE, REPLICATION CLIENT, SHOW VIEW, LOCK TABLES`; `binlog_row_image=FULL` |
| DMS Target 1 | `target-rds-mysql` | RDS endpoint, `admin` user |
| DMS Target 2 | `target-s3-raw` | S3 raw bucket, `addColumnHeader=true` |
| DMS Task 1 | `iot-full-load-cdc` | EC2 MySQL → RDS MySQL |
| DMS Task 2 | `iot-to-s3-raw` | EC2 MySQL → S3 Raw |
| RDS | `rds-iot-mysql` | MySQL 8.0.46, `db.t3.micro`, Single-AZ, Dev/Test template, `rds-sg`, ~$14.71/month |
| RDS Subnet Group | `rds-private-subnet-group` | Auto-created from `sql-migration-vpc` subnets — `private-1-sql-migration` + `private-2-sql-migration` |
| Glue Database | `iot_data_catalog` | Data Catalog |
| Glue Crawler 1 | `iot-raw-crawler` | S3 raw bucket, prefix: `raw_` |
| Glue Crawler 2 | `iot-enriched-crawler` | S3 enriched bucket, prefix: `enriched_` |
| Glue Job | `iot-raw-to-enriched` | Spark, G.1X, 2 workers, Glue 4.0 |
| IAM Role (Glue) | `AWSGlueServiceRole-iot` | `AWSGlueServiceRole` + `AmazonS3FullAccess` + `AmazonDynamoDBFullAccess` |
| DynamoDB Table | `iot-metrics-table` | Partition key: `device_id` (String), Sort key: `timestamp_utc` (String), On-demand capacity — written by Glue |
| Athena Workgroup | `primary` | Default |
| Athena Results | `[enriched-bucket]/athena-results/` | Configured in Athena settings |
| Grafana Workspace | `iot-grafana` | Amazon Managed Grafana — DynamoDB data source — visualization app |
| QuickSight Source | `iot-athena-source` | Athena → `iot_data_catalog` |
| QuickSight Dashboard | `IoT Sensor Dashboard` | Published from analysis |

---

## 📝 Architecture Diagram — Service Interaction Summary

```
IoT Sensors (MQTT Test Client)
    │  publishes to topic: iot/sensors/device01
    ▼
AWS IoT Core  ──[IoT Rule: iot_to_firehose_rule]──────────────────►  Kinesis Firehose
(iot-sensor-device-01)                                               (iot-sensor-delivery-stream)
                                                                              │
                                                               ┌──────────────┤
                                                               │              │
                                                               ▼              ▼
                                                        Lambda MySQL      S3 Backup Bucket
                                                        Writer            (iot-backup-bucket)
                                                        (processes each   [DRP Strategy]
                                                         record)
                                                               │  INSERT
                                                               ▼
                                                        MySQL on EC2   ◄──── Secrets Manager
                                                        (mysql-server-ec2)   (mysql/iot-db-credentials)
                                                        ┌──────────────────────────────────────┐
                                                        │  private-subnet-1                     │
                                                        │  mysql-server-ec2  bastion-host-ec2   │
                                                        └──────────────────────────────────────┘

─────────────────────────── MIGRATION LAYER ────────────────────────────────

MySQL on EC2 ──────────► AWS DMS ─────────┬──────────────► RDS MySQL
                                           │                (rds-iot-mysql)
                                           ▼
                                    S3 Raw Bucket
                                    (dms-output/ CSV)
                                           │
                                           ▼
                                    AWS Glue Spark Job
                                    (iot-raw-to-enriched)
                                           │  enriches + writes Parquet + writes DynamoDB
                                           ├──────────────────────────────► Amazon DynamoDB
                                           │                                (iot-metrics-table)
                                           │                                      │
                                           │                                      ▼
                                           │                              Amazon Managed Grafana
                                           ▼                              (iot-grafana workspace)
                                    S3 Enriched Bucket
                                    (enriched/ partitioned Parquet)
                                           │
                                           ▼
                                    AWS Athena  ──────────────► QuickSight
                                    (SQL queries)               (BI Reports)
```

---

*AWS Services Used: IoT Core · Kinesis Firehose · Lambda · EC2 (MySQL + Bastion) · Secrets Manager · DMS · RDS MySQL · S3 (×3) · AWS Glue (Spark) · Amazon DynamoDB · Amazon Athena · Amazon QuickSight · Amazon Managed Grafana · VPC Endpoints (×7) · IAM*
