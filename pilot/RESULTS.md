# Pilot evidence

Measured on December 11, 2026. The application checks below used local Docker and synthetic recordings.

| Check | Observed result |
| --- | --- |
| Incident investigation | The interrupted recording reference `2026-12-11-01f28d874568` resolved to trace `01f28d874568f3a5f6a05dd2399e65d1`. The official MCP tool returned `capture.voice_lost`, `stop.drain_disconnected`, `save.confirmed` and `link.posted` as four separately identifiable events. |
| Duplicate and restart handling | Two 59-record passes for retry, interrupted, delayed and restart produced 52 unique rows in each eligible tier, with stable first-arrival values. Restart left a finalization start with no observed end. |
| Hourly accounting | The four-case synthetic hour had four observed, one affected and one unknown. The result was provisional with unknown coverage. |
| Retention boundaries | In disposable Core, three recordings crossing midnight contributed three observed and one affected to the start date. A replay and a post-deadline event left the final counts intact. After actual timeline expiry, the hourly and daily counts persisted. |
| Permanent archive | A disposable 30-day month exported 30 daily rows. An independent CSV read reproduced 90 observed, 30 affected and 719 of 720 complete hours. |
| Restore | Three backup cycles, keeping the latest two dates. An isolated Core queried the restored permanent result after hourly expiry and returned three observed, one affected, partial coverage and zero of 24 complete hours. The archived metric definition matched. |
| Cold pilot backup | Quiesced the local stack, streamed 53 files (1,402,880 bytes), restarted the services, and booted the backup separately. The recovered timeline returned the same four interrupted-recording events. |
| Physical cleanup | An isolated 64 MiB filesystem held 151,552 allocated data bytes after writes, 163,840 just after query-time raw expiry, and 77,824 after later cleanup. This experiment used an accelerated 2-second retention check. |
| Disk pressure | A disposable 8 MiB filesystem warned at 75%, returned HTTP 503 at 87.5%, stayed paused through restart at 75%, and resumed admission at 62.5%. |
| Producer outage | Misty’s recording handlers completed one fixture document save and one Discord link acknowledgement while a loopback sink returned 503. Its emitter later reported drops. Voice, document vendor, Discord and sink transport were simulated. |
| Local load | Four concurrent authenticated requests stored 256 distinct observations at the same source timestamp in 3.62 seconds. Median raw count query latency was 3.4 ms during the burst and 3.1 ms for eight sequential baseline reads on Docker Desktop. |
| Email sign-in | Exercised Lighthouse against the Sign in with Misty router from deployed commit `2e22ebb4` using a synthetic directory and mailbox. The approved member completed email login and initialized MCP. Marking that member inactive denied subsequent access. Railway also recorded successful email confirmations on the deployed gateway. A live Lighthouse mailbox and client key have yet to be exercised. |

## Shared TT pilot

On December 11, 2026, TT replayed 59 synthetic recording records twice. Both raw and timeline databases retained 52 unique observations with stable first-arrival timestamps. Looking up the interrupted recording’s synthetic support reference through InfluxData MCP returned four distinct events for voice loss, disconnected drain, confirmed save and posted link. The latest revision for the 20:00 UTC start hour reported four observed recordings, one affected and one unknown, with provisional counts and incomplete coverage.

The private TT gateway started against the production Sign in with Misty issuer. A tailnet peer validated TLS, fetched protected-resource metadata, registered a client with S256 PKCE and reached the browser sign-in page. Anonymous MCP access returned HTTP 401, and an unlisted email returned HTTP 403. Approved-mailbox sign-in from a laptop with TT access remains pending. [Laptop setup](../gateway/README.md#connect-a-laptop-to-the-tt-pilot)

The TT data filesystem has a 2 GiB allocation. Live producer rollout still needs a representative TT research-job performance comparison, sustained storage measurements and a Railway intake route. The pilot uses synthetic traffic. Permanent daily production rows begin after enrollment of a live production stream.
