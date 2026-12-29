---
weight: 70
title: Articles
description: "Articles and additional resources about VictoriaLogs and its use cases."
menu:
  docs:
    parent: 'victorialogs'
    identifier: "victorialogs-articles"
    weight: 70
tags: []
aliases:
- /VictoriaLogs/Articles.html
---

## Third-party articles and slides

Benchmarking and Comparisons:

* [Victorialogs vs Loki - Benchmarking Results by TrueFoundry](https://www.truefoundry.com/blog/victorialogs-vs-loki)
* [VictoriaLogs vs Loki on 24 Million Log Lines: Storage Size, Memory and Search Speed by OPTiM](https://tech-blog.optim.co.jp/entry/2026/12/24/100000)
* [VictoriaLogs vs ClickHouse for Logs by Logchef](https://logchef.app/comparisons/victorialogs-vs-clickhouse/)
* [We rebuilt project logging at Zerops on VictoriaLogs](https://zerops.io/articles/we-rebuilt-project-logging-at-zerops-on-victoria-logs)
* [Rebuilding Licious Logging with Vector and VictoriaLogs](https://www.licious.in/tech-blog/beyond-the-log-line-moving-licious-to-vector-and-victorialogs)
* [VictoriaLogs in Production: 20x Compression and MCP by Optymized](https://optymized.net/blog/victorialogs-production-logging-mcp-case-study)
* [Building HA VictoriaLogs at Hepsiburada: Architecture Decisions, Setup, and Lessons Learned](https://medium.com/@m.emirhanaydin/victorialogs-ile-ha-log-altyap%C4%B1s%C4%B1-kurdum-mimari-kararlar-kurulum-ve-yolda-kar%C5%9F%C4%B1la%C5%9Ft%C4%B1%C4%9F%C4%B1m-sorunlar-34b142497e3f)
* [VictoriaLogs: The Space-Efficient Alternative to Elasticsearch for Log Management](https://medium.com/@kienlt.qn/victorialogs-the-space-efficient-alternative-to-elasticsearch-for-log-management-b9948f4ef05c)
* [Grafana vs. VictoriaLogs vs. Datadog: Real Engineers Weigh In on Observability Stacks](https://medium.com/@PlanB./grafana-vs-victorialogs-vs-datadog-real-engineers-weigh-in-on-observability-stacks-1699558e62c6)
* [Grepping logs remains terrible](https://chronicles.mad-scientist.club/tales/grepping-logs-remains-terrible/)

Kubernetes Deployment and Production:

* [VictoriaLogs: an overview, run in Kubernetes, LogsQL, and Grafana](https://itnext.io/victorialogs-an-overview-run-in-kubernetes-logsql-and-grafana-88e0934a5ccd)
* [Production Kubernetes Logging-VictoriaLogs](https://kiraniyer88.medium.com/production-kubernetes-logging-victorialogs-73ae858aa3e4)
* [Kubernetes Monitoring - A Complete Solution](https://itnext.io/kubernetes-monitoring-a-complete-solution-part-1-architecture-eb5b998658d5)
* [Kubernetes Monitoring - A Complete Solution, Part 8: Logging with VictoriaLogs](https://itnext.io/kubernetes-monitoring-a-complete-solution-part-8-logging-with-victorialogs-f17c44461034)
* [Kubernetes Monitoring - A Complete Solution, Part 9: Talos Linux System Logs with VictoriaLogs and Vector](https://medium.com/@ryanjjacobs/kubernetes-monitoring-a-complete-solution-part-9-talos-linux-system-logs-with-victorialogs-and-65c1f1e44a23)
* [VictoriaMetrics: migrating VMSingle and VictoriaLogs data between Kubernetes clusters](https://itnext.io/victoriametrics-migrating-vmsingle-and-victorialogs-data-between-kubernetes-clusters-23d0cba27cda)
* [VictoriaLogs single server k8s setup gotchas](https://davidhernandez21.github.io/posts/Victorialogs-k8s-stack-gotchas/)

Integration and Data Collection:

* [GDPR-compliant website analytics with nginx, VictoriaLogs and Grafana by ayedo](https://ayedo.de/posts/dsgvo-konforme-website-analytics-mit-nginx-victorialogs-und-grafana/)
* [Vector.dev: introduction, AWS S3 logs, and integration with VictoriaLogs](https://itnext.io/vector-dev-introduction-aws-s3-logs-and-integration-with-victorialogs-d3585d7d9218)
* [Using Vector and VictoriaLogs for Collect Switch Syslog](https://blog.vitalvas.com/post/2024/12/02/using-vector-and-victorialogs-for-collect-switch-syslog/)
* [Using pebble to ship application logs to VictoriaLogs by NNDI](https://blog.nndi.cloud/posts/using-pebble-to-send-logs-to-loki/)
* [How to Extend Percona Monitoring and Management to Add Logging Functionality](https://www.percona.com/blog/how-to-extend-percona-monitoring-and-management-to-add-logging-functionality/)
* [Getting Victoria Logs running on FreeBSD](https://dan.langille.org/2026/06/14/getting-victoria-logs-running-on-freebsd/)
* [Getting Nginx logs into Victoria-Logs](https://dan.langille.org/2026/06/17/getting-nginx-logs-into-victoria-logs/)
* [Easy Mode Monitoring and Logging with Shiftmon](https://www.wearedevelopers.com/en/videos/2114/easy-mode-monitoring-and-logging-with-shiftmon)
* [Central logs and a cheap event store with VictoriaLogs](https://piwowarpawel.com/articles/victorialogs-logs-and-events/)
* [VictoriaLogs for my homelab](https://blog.javapapo.com/posts/2026/09/13/)
* [How to Export VulnCheck Canary Data to VictoriaLogs](https://www.vulncheck.com/blog/vlogs_tutorial)

Grafana and Visualization:

* [VictoriaLogs: a Grafana dashboard for AWS VPC Flow Logs - migrating from Grafana Loki](https://itnext.io/victorialogs-a-grafana-dashboard-for-aws-vpc-flow-logs-migrating-from-grafana-loki-c0cc0f1c3186)
* [VictoriaLogs: creating Recording Rules with VMAlert](https://itnext.io/victorialogs-creating-recording-rules-with-vmalert-f606c2b94c5e)
* [We Rebuilt Kibana Discover and OpenSearch Alerting for VictoriaLogs as Grafana Plugins](https://medium.com/@m.emirhanaydin/we-rebuilt-kibana-discover-and-opensearch-alerting-for-victorialogs-as-grafana-plugins-246080ab5227)

Architecture and Technical Deep Dives:

* [VictoriaLogs Source Reading by Greptime](https://greptime.com/blogs/2025-02-27-victorialogs-source-reading-greptimedb)
* [VictoriaLogs: What if logs management became simple and performant?](https://blog.ogenki.io/post/series/observability/logs/)

Tutorials and Getting Started:

* [Centralized Logging with VictoriaLogs: Powering Up Your Observability](https://medium.com/@veivxl/centralized-logging-with-victorialogs-powering-up-your-observability-0bf1cdfdb91b)

AI and Automation:

* [AI: writing an MCP server for VictoriaLogs](https://itnext.io/ai-writing-an-mcp-server-for-victorialogs-b0c07ab5dda0)
* [Building a VictoriaLogs MCP Server with Kagent: A Complete Journey from Zero to POC](https://medium.com/@denismarshalltumakov/building-a-victorialogs-mcp-server-with-kagent-a-complete-journey-from-zero-to-poc-a3f49bdc57a9)
* [Claude Code: creating Kubernetes debugging AI Agent for VictoriaMetrics](https://rtfm.co.ua/en/claude-code-creating-kubernetes-debugging-ai-agent-for-victoriametrics/)

## Our articles

Comparisons and Technical Explanations:

* [Why VictoriaLogs is a better alternative to Grafana Loki?](https://itnext.io/why-victorialogs-is-a-better-alternative-to-grafana-loki-7e941567c4d5)
* [Benchmarking Kubernetes Log Collectors: vlagent, Vector, Fluent Bit, OpenTelemetry Collector, and more](https://victoriametrics.com/blog/log-collectors-benchmark-2026/)
* [How do open source solutions for logs work](https://itnext.io/how-do-open-source-solutions-for-logs-work-elasticsearch-loki-and-victorialogs-9f7097ecbc2f)
* [VictoriaLogs Basics: What You Need to Know, with Examples & Visuals](https://victoriametrics.com/blog/victorialogs-architecture-basics/)
* [VictoriaLogs Practical Ingestion Guide for Message, Time and Streams](https://victoriametrics.com/blog/victorialogs-concepts-message-time-stream/)
* [How VictoriaLogs Stores Your Logs in a Columnar Layout](https://victoriametrics.com/blog/victorialogs-internals-columnar-storage-on-disk/)

Product Announcements and Features:

* [VictoriaMetrics Efficiently Simplifies Log Complexity with VictoriaLogs](https://victoriametrics.com/blog/victoriametrics-efficiently-simplifies-log-complexity-with-victorialogs/)
* [VictoriaLogs Unleashed: Cluster Version Now Available for Exceptional, Linear Scaling](https://victoriametrics.com/blog/victorialogs-unleashed-cluster-version-now-available-for-exceptional-linear-scaling/)
* [MCP Server Integration & Much More: What's New in VictoriaMetrics Cloud Q2 2025](https://victoriametrics.com/blog/q2-2025-whats-new-victoriametrics-cloud/)

Tech Talks and Presentations:

* [From Chaos to Clarity with VictoriaLogs](https://victoriametrics.com/blog/victoriametrics-tech-talk-stream-from-chaos-to-clarity-with-victorialogs/)
