# Demo video script (about three minutes)

Record at 1080p with a terminal on the left and a browser on the right. Run `./scripts/demo.sh` once before
recording and leave the stack running, so nothing on camera waits on image builds.

| Time | Show | Say |
|---|---|---|
| 0:00 | `e2e/README.md` diagram on GitHub | "This is an order platform in the middle of a migration. New orders go through .NET services, but the legacy SQL Server shop still ships them and every report still reads it. Three of my repos run here as one system." |
| 0:20 | Terminal: the `curl -X POST localhost:8080/orders` line from `demo.sh` with a new amount | "I place an order through the new Orders API. It saves the order and an outbox row in one transaction, so the event can't be lost." |
| 0:35 | `curl -s localhost:8080/orders \| jq '.[0]'` | "A second later the payments service has captured it, and the order is Paid." |
| 0:45 | Browser: Jaeger, newest `orders-api` trace | "One trace covers the HTTP call, both Kafka hops and both services, because the trace context travels with the outbox row." |
| 1:05 | `./scripts/query.sh`, section 2 | "The bridge has written the order into the legacy shop and marked it PAID. If it crashes and replays, the mapping table makes that a no-op." |
| 1:25 | Ship it in SQL Server: the `UPDATE dbo.orders SET status = 'SHIPPED'` line from `demo.sh` with the new id | "Now the legacy app ships it. That's a change the new services know nothing about." |
| 1:35 | `./scripts/query.sh`, section 3 | "Debezium picked the change up from SQL Server's log, and Kafka Streams has the serving table current, enriched with the customer's name and tier." |
| 1:55 | `./scripts/run-dbt.sh` | "The same changes land in the warehouse. dbt builds customer history as a type 2 dimension and an incremental order fact, and runs 31 tests." |
| 2:15 | Browser: dbt docs at localhost:8081, open the lineage graph from `fct_orders` | "The lineage runs from the raw change log to the revenue marts. This same site is published from CI for the repo." |
| 2:35 | `./scripts/query.sh`, section 4 | "Revenue is reported by the tier the customer had when they ordered, not today's tier, and the cancelled order is out." |
| 2:50 | README "Design notes" table | "The decisions behind each piece are written down in the repos. Thanks for watching." |

Tips: increase the terminal font to 18pt, hide the prompt path, and keep each command typed in advance in a
scratch file so you can paste instead of type.
