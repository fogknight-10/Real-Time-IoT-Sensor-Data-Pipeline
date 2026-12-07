# Design diagrams

Status: as built (container v8.6). Written as Mermaid so GitHub draws them and the team can edit them in a pull request. They show the design described in `docs/decisions/` as implemented in the container.

| File | Diagram(s) | Guideline item |
|---|---|---|
| `01_context_and_data_flow.md` | Context diagram (DFD level 0), data flow diagram (level 1) | Data flow diagrams |
| `02_er_diagram.md` | Entity relationship diagram, logical and physical notes | ER diagram, schema, normalization |
| `03_sequence_ingest_to_dashboard.md` | Sequence diagram, one event from device to dashboard | Sequence diagram |
| `04_activity_event_processing.md` | Activity diagram of the per-event checks | Activity diagram |
| `05_deployment_and_components.md` | Deployment diagram, component diagram | Deployment and component diagrams |
| `06_dashboard_wireframes.md` | Grafana dashboard wireframes | Mock-ups / wireframes |

Check the syntax of every diagram with `node check.mjs docs/design/*.md` (see `docs/design/CHECKING.md`).
