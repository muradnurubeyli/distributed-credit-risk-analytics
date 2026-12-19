# MapReduce layer

Two jobs in Java. Both use a combine function that can be switched off with `-Driskbytes.combine=false`.

| Job | Input | Key | Value |
|---|---|---|---|
| `DefaultRateJob` | applications | a chosen column | applications, defaults |
| `PaymentHistoryJob` | instalment payments | applicant id | payments, late payments, days late, paid cents |

```mermaid
flowchart LR
  split["input split"] --> map["map function<br/>parse one line"]
  map --> comb["combine function<br/>partial sums"]
  comb --> shuf["shuffle<br/>partition and sort"]
  shuf --> red["reduce function<br/>final sums"]
  red --> out["part files"]
```

- Values are **counts and sums**, never averages, so combining is safe.
- The driver reads the CSV header once and mappers find columns by name.
- `CsvLine` handles quoted commas such as `"Spouse, partner"`.

```bash
hadoop jar /opt/jobs/riskbytes-mapreduce.jar az.riskbytes.mr.DefaultRateJob <input> <output> NAME_INCOME_TYPE
```
