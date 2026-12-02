# Receiving S3CompareService Alerts with Azure Logic Apps

A step-by-step guide for people who have not used Azure Logic Apps before. By the end you will have an Azure Logic App
that receives S3CompareService alerts and posts them to a Microsoft Teams channel (or sends an e-mail), and you will
have tested it end to end.

Allow about 30 minutes. You do not need to write any code.

> Azure portal screens change from time to time. If a button or menu has a slightly different name than shown here,
> look for the closest match; the steps stay the same.

---

## Contents

1. [How it works](#1-how-it-works)
2. [What you need](#2-what-you-need)
3. [Create a resource group](#3-create-a-resource-group)
4. [Create the Logic App](#4-create-the-logic-app)
5. [Add the HTTP trigger](#5-add-the-http-trigger)
6. [Send a test request from PowerShell](#6-send-a-test-request-from-powershell)
7. [Route each alert type](#7-route-each-alert-type)
8. [Post to Teams or send an e-mail](#8-post-to-teams-or-send-an-e-mail)
9. [Connect S3CompareService](#9-connect-s3compareservice)
10. [Security](#10-security)
11. [Troubleshooting](#11-troubleshooting)
12. [Reference: the messages the service sends](#12-reference-the-messages-the-service-sends)

---

## 1. How it works

```
S3CompareService  --HTTPS POST (JSON)-->  Logic App HTTP trigger  -->  Teams / e-mail / SMS / ticket
```

- After a scan, when a threshold is crossed or a scan fails, the service sends a **POST** request with a **JSON** body
  to a URL you give it. It also sends one for the optional daily status report and for the test button.
- A Logic App's **"When an HTTP request is received"** trigger creates that URL. Every request starts a Logic App
  *run*, and the run's steps decide what to do with the message.
- The service only needs an **HTTP 2xx** answer. The trigger answers `202 Accepted` automatically, so you do not have
  to add a response step.
- Requests go **out** from the server running the service on port **443** (HTTPS). Nothing in Azure connects back to
  the service, so you do not need to open any inbound ports.

## 2. What you need

| Item | Notes |
|---|---|
| An Azure subscription | You need **Contributor** rights (or higher) on a subscription or resource group. A free or pay-as-you-go subscription works. |
| A Microsoft Teams channel *or* an Office 365 mailbox | The Logic App posts or sends as the account you sign in with when you create the connection in step 8. |
| Access to the S3CompareService UI | Used to paste the URL and press **Test Azure Webhook**. |
| Outbound HTTPS from the service host | The server must be able to reach `*.logic.azure.com` on port 443. If your network uses a proxy or firewall allow-list, ask for this address to be allowed. |

**Cost:** On the **Consumption** plan (used below), you pay per action that runs. Alert traffic is a handful of runs
per day, which normally costs a few cents a month. Check the
[Logic Apps pricing page](https://azure.microsoft.com/pricing/details/logic-apps/) for current rates.

## 3. Create a resource group

A resource group is a folder that keeps related Azure items together, so you can find or delete them later.

1. Sign in to the [Azure portal](https://portal.azure.com).
2. In the top search bar type **Resource groups** and open it.
3. Select **+ Create**.
4. Fill in:
   - **Subscription:** your subscription.
   - **Resource group:** for example `rg-s3compare-alerts`.
   - **Region:** one close to you, for example *East US*.
5. Select **Review + create**, then **Create**.

## 4. Create the Logic App

1. In the top search bar type **Logic apps** and open it.
2. Select **+ Add**.
3. Choose the **Consumption** plan (*Multi-tenant*), and then **Select**.
   - *Consumption* is simple and cheap for low traffic. *Standard* is for heavier or private-network workloads and is
     not needed here.
4. Fill in:
   - **Resource group:** `rg-s3compare-alerts`
   - **Logic App name:** for example `la-s3compare-alerts`
   - **Region:** the same region as the resource group
   - **Enable log analytics:** *No* (you can turn it on later)
5. Select **Review + create**, then **Create**. Wait for *"Your deployment is complete"*, then select
   **Go to resource**.

## 5. Add the HTTP trigger

1. In the Logic App's left menu open **Development Tools > Logic app designer**.
2. Select **Add a trigger**, search for **Request**, and choose **When an HTTP request is received**.
3. In **Request Body JSON Schema**, paste the schema below. It tells the designer which fields exist so you can pick
   them from lists in later steps. It covers every message type the service sends, and it marks nothing as required,
   so no message is rejected.

<details>
<summary><b>Request Body JSON Schema</b> (select to expand, then copy)</summary>

```json
{
  "type": "object",
  "properties": {
    "alertType":           { "type": "string" },
    "severity":            { "type": "string" },
    "message":             { "type": "string" },
    "timestampUtc":        { "type": "string" },
    "jobId":               { "type": "string" },
    "jobName":             { "type": "string" },
    "runId":               { "type": "string" },
    "status":              { "type": "string" },
    "isThresholdBreached": { "type": "boolean" },
    "isCritical":          { "type": "boolean" },
    "breachReasons":       { "type": "array", "items": { "type": "string" } },
    "issues":              { "type": "array", "items": { "type": "string" } },
    "metrics": {
      "type": "object",
      "properties": {
        "objectsEvaluated":       { "type": "integer" },
        "objectsCompared":        { "type": "integer" },
        "matchedCount":           { "type": "integer" },
        "confirmedDisparities":   { "type": "integer" },
        "inFlightReplicationLag": { "type": "integer" },
        "totalRawDifferences":    { "type": "integer" },
        "missingInBucketB":       { "type": "integer" },
        "missingInBucketA":       { "type": "integer" },
        "sizeMismatches":         { "type": "integer" },
        "eTagMismatches":         { "type": "integer" },
        "contentMismatches":      { "type": "integer" },
        "sequenceGaps":           { "type": "integer" },
        "contentCheckErrors":     { "type": "integer" },
        "durationSeconds":        { "type": "number" },
        "scansCompleted24h":      { "type": "integer" },
        "failedScans24h":         { "type": "integer" },
        "totalScans24h":          { "type": "integer" },
        "lastScanTimeUtc":        { "type": ["string", "null"] }
      }
    },
    "bucketA": {
      "type": "object",
      "properties": { "name": { "type": "string" }, "endpoint": { "type": "string" }, "region": { "type": "string" } }
    },
    "bucketB": {
      "type": "object",
      "properties": { "name": { "type": "string" }, "endpoint": { "type": "string" }, "region": { "type": "string" } }
    }
  }
}
```

</details>

4. Leave **Method** empty (the trigger then accepts POST, which is what the service uses).
5. Select **Save** on the designer toolbar. A Logic App needs at least one step after the trigger before it can be
   saved, so add a placeholder now: select **+** under the trigger, choose **Add an action**, search **Compose**,
   select it, type `received` in **Inputs**, then **Save**. (You will replace it in step 7.)
6. Open the trigger again. The **HTTP URL** field is now filled in. Copy it with the copy icon.

> **The URL is a password.** It contains a signature (`sig=...`) that lets anyone holding it start your Logic App.
> Do not paste it into chat, tickets or e-mail. See [Security](#10-security).

## 6. Send a test request from PowerShell

Before connecting the service, check that the Logic App receives requests. On any machine with internet access, open
PowerShell and run the following, replacing the URL with your own:

```powershell
$url  = '<paste the HTTP URL here>'
$body = @{
  alertType = 'TestNotification'
  message   = 'Hello from PowerShell'
  timestampUtc = (Get-Date).ToUniversalTime().ToString('o')
} | ConvertTo-Json
Invoke-WebRequest -Method Post -Uri $url -Body $body -ContentType 'application/json' | Select-Object StatusCode
```

You should see `StatusCode 202`. In the portal, open the Logic App's **Overview** page and select the **Runs history**
tab. A new run with status **Succeeded** appears. Select it to see the request body you sent; this view is your main
debugging tool.

## 7. Route each alert type

The service sends five kinds of message. The `alertType` field says which one it is:

| `alertType` | When it is sent | Suggested handling |
|---|---|---|
| `TestNotification` | **Test Azure Webhook** button | Post a short "test received" note |
| `S3DisparityThresholdBreach` | A scan crossed an alert threshold, **or the scan failed** (`status` = `Failed`) | Urgent post / e-mail |
| `S3AuditStatusDigest` | Every scan, when "notify on success" is on and no threshold was crossed | Optional, informational |
| `DailyDigestAttentionNeeded` | Daily status report found problems | Post / e-mail |
| `DailyDigestAllClear` | Daily status report, everything healthy | Optional, informational |

A **Switch** step sends each type down its own path:

1. In the designer, delete the placeholder **Compose** step (select it, then the **...** menu, **Delete**).
2. Select **+** under the trigger, **Add an action**, search **Switch** (under *Control*), and select it.
3. Click in **On**, choose **Dynamic content**, and pick **alertType**.
4. For **Case**, enter `S3DisparityThresholdBreach` in **Equals**.
5. Select **+** next to the case to add more, one for each `alertType` you want to handle. Types you do not add go
   to **Default**, where you can leave nothing (the message is ignored) or add a catch-all post.

> **Tip:** If you only want urgent alerts, use a single **Condition** step instead of a Switch:
> `alertType` *is equal to* `S3DisparityThresholdBreach`, **or** `alertType` *is equal to* `DailyDigestAttentionNeeded`.

## 8. Post to Teams or send an e-mail

Add the actions inside the case(s) you created. The first time you use each connector it asks you to **Sign in**; the
messages are then posted or sent as that account. Use a shared or service account if your organisation prefers.

### Option A: Microsoft Teams channel

1. Inside a case, select **Add an action**, search **Post message in a chat or channel** (*Microsoft Teams*).
2. Sign in when prompted.
3. Set:
   - **Post as:** *Flow bot* (or *User*)
   - **Post in:** *Channel*
   - **Team** and **Channel:** pick from the lists
4. In **Message**, mix text with dynamic content (type `/` or select the lightning icon to insert fields). For the
   `S3DisparityThresholdBreach` case:

```
⚠️ S3 disparity alert: job "@{triggerBody()?['jobName']}"
Status: @{triggerBody()?['status']}
Confirmed disparities: @{triggerBody()?['metrics']?['confirmedDisparities']}
Missing in B: @{triggerBody()?['metrics']?['missingInBucketB']}   Missing in A: @{triggerBody()?['metrics']?['missingInBucketA']}
Objects evaluated: @{triggerBody()?['metrics']?['objectsEvaluated']}
Reasons: @{join(coalesce(triggerBody()?['breachReasons'], createArray()), '; ')}
Buckets: @{triggerBody()?['bucketA']?['name']} vs @{triggerBody()?['bucketB']?['name']}
Run ID: @{triggerBody()?['runId']}  (@{triggerBody()?['timestampUtc']} UTC)
```

   The `@{...}` parts are **expressions**. To add one, select **Insert expression** (*fx*), paste the part *inside*
   the braces (for example `triggerBody()?['jobName']`), and select **Add**. The `?` means "if the field is missing,
   use nothing instead of failing".

   For the daily report cases, use `message` and the list of `issues`:

```
@{triggerBody()?['message']}
Scans in last 24 h: @{triggerBody()?['metrics']?['totalScans24h']} (failed: @{triggerBody()?['metrics']?['failedScans24h']})
```

### Option B: E-mail (Office 365 Outlook)

1. Inside a case, select **Add an action**, search **Send an email (V2)** (*Office 365 Outlook*), and sign in.
2. **To:** the recipient address or distribution list.
3. **Subject:** `S3 alert: @{triggerBody()?['jobName']} - @{triggerBody()?['status']}`
4. **Body:** reuse the message text from option A.

> S3CompareService can also send e-mail itself over SMTP. Use the Logic App when you want Teams, SMS, a ticketing
> system or anything else Logic Apps connects to (there are hundreds of connectors, such as ServiceNow, PagerDuty,
> Twilio and Slack).

Select **Save**, then repeat the PowerShell test from step 6 with `alertType = 'S3DisparityThresholdBreach'` and a
`jobName` to check that the post or e-mail arrives.

## 9. Connect S3CompareService

1. Open the S3CompareService UI and go to the **Comparison Jobs** tab.
2. Select the job, and in its alerting section:
   - Tick **Enable Alerting** (nothing is sent while this is off).
   - Tick **Alert on Disparities** and set the thresholds you want.
   - Paste the HTTP URL into **Azure Webhook URL (Logic App / Azure Function / Action Group)**. The box hides the
     value like a password, and the service stores it encrypted.
   - Optional: tick **Send Daily Status Report / All-Clear** for a daily message.
3. Select **Test Azure Webhook**. You should see
   *"Azure Webhook responded with HTTP 202 Accepted. Connection verified!"*, and a new run in the Logic App's
   **Runs history** with `alertType` = `TestNotification`.
4. Select **Save Job**.

Each job has its own URL setting. Several jobs can share one Logic App; use `jobName` in your messages to tell them
apart.

The test button sends from the **service** machine, so it also proves the service host can reach Azure through your
network.

## 10. Security

- **Treat the URL as a secret.** Anyone with it can start runs (they cannot read your data, but they could send fake
  alerts). If it leaks, regenerate it: in the Logic App open **Settings > Access keys**, select
  **Regenerate** for the *Primary* key, then copy the new URL from the trigger and paste it into each job.
- **Limit who can call it (optional).** In the Logic App open **Settings > Workflow settings**. Under
  **Access control configuration > Allowed inbound IP addresses**, choose **Specific IP ranges** and enter the
  public IP address your service host's traffic leaves from (your network team can tell you). Requests from anywhere
  else are then refused.
- **What is in the messages.** Job names, run IDs, counts and bucket names/endpoints. No access keys, secrets or object
  contents are sent. Object keys are not included in webhook messages.
- **Run history keeps the message bodies** for the retention period you set (default 90 days) under
  **Settings > Workflow settings > Run history retention**.

## 11. Troubleshooting

Check both sides: the service's **Service Audit Logs** tab, and the Logic App's **Runs history**.

| What you see | Likely cause | Fix |
|---|---|---|
| Test button: *"Webhook request failed: ... No such host is known"* or a timeout | The service host cannot reach Azure (DNS, firewall or proxy) | Allow outbound HTTPS to `*.logic.azure.com`. Run the PowerShell test from step 6 **on the service host** to confirm. |
| Test button: *HTTP 401* or *403* | The URL is incomplete or the key was regenerated, or the caller's IP is not in the allowed list | Copy the URL again from the trigger (it is long; make sure nothing was cut off). Check **Allowed inbound IP addresses**. |
| Test button: *HTTP 404* | The Logic App is disabled or was deleted | On the Logic App's **Overview**, select **Enable**. |
| Test button: *HTTP 400* | **Schema validation** was turned on in the trigger settings and a field did not match | Turn off schema validation in the trigger's **Settings**, or use the schema above unchanged. |
| Run appears but its status is **Failed** | A later step failed (for example a Teams sign-in expired) | Open the run, select the red step to read the error. Re-sign in under **API connections** in the resource group if needed. |
| No run appears at all, and the audit log has no webhook line | Alerting is off or no threshold was crossed | Check **Enable Alerting** and the thresholds. Use **Test Azure Webhook** to confirm delivery. |
| Audit log: *"Failed to dispatch Azure Webhook alert: ..."* | Delivery error; the message says why | Use the rows above. Deliveries are abandoned after 30 s by default (`S3Compare:Notifications:DeliveryTimeoutSeconds`). |
| Message shows blank values | A field does not exist for that `alertType` (for example `breachReasons` in a daily report) | Use the fields listed for that type in section 12. |

Successful deliveries are recorded in the audit log as
*"Azure Webhook alert dispatched successfully for job '...'"* or *"Daily ... webhook dispatched to Azure for job '...'"*,
so a screenshot of the audit log and the matching Logic App run is usually enough to diagnose a problem.

## 12. Reference: the messages the service sends

All messages are `POST` with `Content-Type: application/json; charset=utf-8`. Field names are camelCase. Times are
ISO 8601 UTC.

### Scan alert (`S3DisparityThresholdBreach` or `S3AuditStatusDigest`)

```json
{
  "alertType": "S3DisparityThresholdBreach",
  "severity": "High",
  "timestampUtc": "2026-12-02T14:05:12.3456789Z",
  "jobId": "3f2a...",
  "jobName": "contoso-archive-vs-wasabi",
  "runId": "9c1e...",
  "status": "Completed",
  "isThresholdBreached": true,
  "breachReasons": [ "Confirmed Disparities: 312 (Exceeds threshold of 0)" ],
  "metrics": {
    "objectsEvaluated": 5931836,
    "matchedCount": 5917157,
    "confirmedDisparities": 312,
    "inFlightReplicationLag": 41,
    "totalRawDifferences": 353,
    "missingInBucketB": 312,
    "missingInBucketA": 0,
    "sizeMismatches": 0,
    "eTagMismatches": 0,
    "contentMismatches": 0,
    "sequenceGaps": 0,
    "contentCheckErrors": 0,
    "durationSeconds": 296.4
  },
  "bucketA": { "name": "archive-primary", "endpoint": "https://s3.us-east-1.wasabisys.com", "region": "us-east-1" },
  "bucketB": { "name": "archive-replica", "endpoint": "https://s3.us-west-1.wasabisys.com", "region": "us-west-1" }
}
```

- `severity` is `High` for `S3DisparityThresholdBreach` and `Informational` for `S3AuditStatusDigest`.
- A **failed scan** also uses `S3DisparityThresholdBreach`, with `status` = `Failed`. Use `status` to tell a failure
  apart from a threshold breach.
- `confirmedDisparities` excludes objects still inside the replication grace period (`inFlightReplicationLag`).

### Daily status report (`DailyDigestAllClear` or `DailyDigestAttentionNeeded`)

```json
{
  "alertType": "DailyDigestAttentionNeeded",
  "jobId": "3f2a...",
  "jobName": "contoso-archive-vs-wasabi",
  "isCritical": true,
  "status": "AttentionNeeded",
  "issues": [ "1 scan(s) failed in the past 24 hours." ],
  "message": "Daily status for 'contoso-archive-vs-wasabi': 1 scan(s) failed in the past 24 hours.",
  "timestampUtc": "2026-12-02T08:00:03.1234567Z",
  "metrics": {
    "scansCompleted24h": 3,
    "failedScans24h": 1,
    "totalScans24h": 4,
    "objectsCompared": 5931836,
    "matchedCount": 5917157,
    "confirmedDisparities": 0,
    "inFlightReplicationLag": 0,
    "lastScanTimeUtc": "2026-12-02T06:12:40.0000000Z"
  }
}
```

For `DailyDigestAllClear`, `isCritical` is `false`, `status` is `AllClear` and `issues` is empty.

### Test message (`TestNotification`)

```json
{
  "alertType": "TestNotification",
  "message": "This is a test alert from S3CompareService verifying Azure Webhook connectivity.",
  "timestampUtc": "2026-12-02T14:00:00.0000000Z"
}
```

---

**Clean up:** to remove everything this guide created, delete the resource group `rg-s3compare-alerts`. That deletes
the Logic App and its connections. Then clear the webhook URL from each job in S3CompareService.
