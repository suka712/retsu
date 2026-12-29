#!/usr/bin/env python3
"""Prints the Grafana dashboard. Queue totals are replicated, so queries take one
node's value (max) instead of adding nodes up."""
import json

DS = {"type": "prometheus", "uid": "retsu"}
panels, y = [], 0


def panel(kind, title, exprs, x, w, h=8, unit="short", desc="", thresholds=None, **options):
    defaults = {"unit": unit}
    if kind == "timeseries":
        defaults["min"] = 0
        defaults["custom"] = {"lineWidth": 2, "fillOpacity": 0, "showPoints": "never", "spanNulls": False}
        options = {"tooltip": {"mode": "multi", "sort": "desc"}, "legend": {"displayMode": "list", "placement": "bottom"}}
    if thresholds:
        defaults["thresholds"] = {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in thresholds]}
        defaults["color"] = {"mode": "thresholds"}
    panels.append({
        "id": len(panels) + 1, "type": kind, "title": title, "description": desc, "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": {"defaults": defaults, "overrides": []}, "options": options,
        "targets": [{"refId": chr(65 + i), "datasource": DS, "expr": e, "legendFormat": l, "instant": kind != "timeseries"}
                    for i, (e, l) in enumerate(exprs)],
    })


stat = {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "none"}
panel("stat", "Nodes up", [('sum(up{job="retsu"})', "")], 0, 6, 4, thresholds=[(None, "red"), (2, "orange"), (3, "green")],
      desc="Two of three are enough to keep working.", **stat)
panel("stat", "Leaders", [("sum(retsu_raft_leader)", "")], 6, 6, 4, thresholds=[(None, "red"), (1, "green"), (2, "red")],
      desc="Anything but 1 for more than a few seconds means nothing is accepted.", **stat)
panel("stat", "Dead jobs", [('sum(max by (queue) (retsu_queue_jobs{state="dead"})) or vector(0)', "")], 12, 6, 4,
      thresholds=[(None, "green"), (1, "red")], desc="Jobs that ran out of attempts and need a person.", **stat)
panel("stat", "Next scheduled run", [("min(max by (schedule) (retsu_schedule_next_timestamp_seconds)) * 1000", "")], 18, 6, 4,
      unit="dateTimeFromNow", **stat)
y = 4
panel("timeseries", "Waiting jobs", [('max by (queue) (retsu_queue_jobs{state="ready"})', "{{queue}}")], 0, 12,
      desc="Ready and not yet picked up. Steady growth means too few workers, or none.")
panel("timeseries", "Completed per minute", [("max by (queue) (rate(retsu_queue_completed_total[5m])) * 60", "{{queue}}")], 12, 12)
y = 12
panel("timeseries", "Failed attempts and lost leases, last hour", [
    ("max by (queue) (increase(retsu_queue_retried_total[1h]))", "{{queue}} retried"),
    ("max by (queue) (increase(retsu_queue_expired_total[1h]))", "{{queue}} lease expired")], 0, 12)
panel("timeseries", "Schedule fires, last 24 hours", [
    ("max by (schedule, outcome) (increase(retsu_schedule_fires_total[1d]))", "{{schedule}} {{outcome}}")], 12, 12)
y = 20
panel("timeseries", "Commit time", [
    ("histogram_quantile(0.5, sum by (le) (rate(retsu_commit_seconds_bucket[5m])))", "p50"),
    ("histogram_quantile(0.99, sum by (le) (rate(retsu_commit_seconds_bucket[5m])))", "p99")], 0, 8, unit="s",
      desc="Time to replicate and apply one log entry.")
panel("timeseries", "Entries behind the leader", [
    ("scalar(max(retsu_raft_commit_index)) - retsu_raft_applied_index", "{{node}}")], 8, 8)
panel("timeseries", "Memory", [
    ('process_resident_memory_bytes{job="retsu"}', "{{node}}"),
    ("max(retsu_jobs_bytes)", "jobs"), ("min(retsu_jobs_limit_bytes)", "limit on jobs")], 16, 8, unit="bytes",
      desc="Every node holds every job, less the payloads that are on disk. Enqueues are refused once jobs reach the limit. macOS nodes may not report theirs.")
y = 28
panel("timeseries", "Disk left", [
    ("retsu_disk_free_bytes - retsu_disk_reserve_bytes", "{{node}}")], 0, 12, unit="bytes",
      desc="Until a node is down to its reserve. Then the cluster takes no more jobs.")
panel("timeseries", "Payloads", [
    ("max(retsu_payloads_bytes)", "of all jobs"), ("retsu_payload_files_bytes", "{{node}} files")], 12, 12, unit="bytes")

print(json.dumps({"uid": "retsu", "title": "Retsu", "schemaVersion": 41, "version": 1, "refresh": "30s",
                  "time": {"from": "now-24h", "to": "now"}, "timezone": "browser", "panels": panels}, indent=1))
