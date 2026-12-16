# Demo Test 4 Verification

## Result

**PASS**

Test 4 (Demo Test 3 autoscaling script) ran the Filter + Fields (`0-2`) pipeline from
`./scripts/demo_test3.sh` on `MP4-data/dataset2.csv` (`9,000` rows, `3,473`
matching `SIGN_REGULATORY`, `exactly_once=false`, `autoscale=true`, `RATE=150`,
`LW=20`, `HW=50`).

- Run ID: `ade51cec-5d8f-4937-bd64-4ddff7c27ec0`
- Source: `MP4-data/dataset2.csv`
- Output: `test3_out`
- Reconstituted file: `/tmp/test3_out.csv`
- Output lines: `3475` (`>= 3473`, at-least-once delivery confirmed)
- Keyword check (`R8-3` in columns `0-2`): `310` (matches `310` `R8-3` rows among `SIGN_REGULATORY` matches)

## Observed Sample Output

```csv
"758,419","708,870",R7-20
"224,537","193,260",R7-201P
"799,281","800,126",R2-5P
"733,011","706,598",R7-201P
"767,814","777,146",R7-22
"627,062","614,410",R8-3
"794,652","803,915",R7-201P
"793,981","800,037",R7-2
"749,991","711,463",R7-2
"557,271","273,351",R3-5
```

## Observed Leader Audit Trail (`8801`)

```text
new_tasks=3 task=655d7935-88b5-449e-9f04-5f911f064873 vm=fa26-cs425-8803.cs.illinois.edu pid=292738 audit_file=audit_logs/task_655d7935-88b5-449e-9f04-5f911f064873_s2_1796661272771864144.log
2026-12-07T10:34:32.800550991-06:00 [TASK_START] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=2 task=655d7935-88b5-449e-9f04-5f911f064873 vm=fa26-cs425-8803.cs.illinois.edu pid=292738 op_exe=./bin/fields audit_file=audit_logs/task_655d7935-88b5-449e-9f04-5f911f064873_s2_1796661272771864144.log
2026-12-07T10:34:50.295614594-06:00 [AUTOSCALE_DOWN] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=2 avg_rate=16.65 lw=20 new_tasks=2 stopped_task=655d7935-88b5-449e-9f04-5f911f064873 vm=fa26-cs425-8803.cs.illinois.edu pid=292738
2026-12-07T10:34:50.295669987-06:00 [TASK_END] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=2 task=655d7935-88b5-449e-9f04-5f911f064873 vm=fa26-cs425-8803.cs.illinois.edu pid=292738
2026-12-07T10:34:53.291569745-06:00 [AUTOSCALE_DOWN] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=2 avg_rate=17.50 lw=20 new_tasks=1 stopped_task=662a949f-0717-4490-8ee8-0320dd8d5cdb vm=fa26-cs425-8810.cs.illinois.edu pid=223828
2026-12-07T10:34:53.291629003-06:00 [TASK_END] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=2 task=662a949f-0717-4490-8ee8-0320dd8d5cdb vm=fa26-cs425-8810.cs.illinois.edu pid=223828
2026-12-07T10:35:10.26952886-06:00 [AUTOSCALE_DOWN] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=1 avg_rate=11.00 lw=20 new_tasks=3 stopped_task=bde669a2-f8d9-4b18-a80d-ef71f6ea1825 vm=fa26-cs425-8809.cs.illinois.edu pid=239617
2026-12-07T10:35:10.269810104-06:00 [TASK_END] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=1 task=bde669a2-f8d9-4b18-a80d-ef71f6ea1825 vm=fa26-cs425-8809.cs.illinois.edu pid=239617
2026-12-07T10:35:13.26433559-06:00 [AUTOSCALE_DOWN] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=1 avg_rate=0.00 lw=20 new_tasks=2 stopped_task=29c9bb0a-a0fe-4c64-a145-10ab6700c48c vm=fa26-cs425-8808.cs.illinois.edu pid=277982
2026-12-07T10:35:13.264374589-06:00 [TASK_END] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=1 task=29c9bb0a-a0fe-4c64-a145-10ab6700c48c vm=fa26-cs425-8808.cs.illinois.edu pid=277982
2026-12-07T10:35:16.260574267-06:00 [AUTOSCALE_DOWN] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=1 avg_rate=0.00 lw=20 new_tasks=1 stopped_task=03eb457c-e88e-4521-aaf1-ac30734016c9 vm=fa26-cs425-8807.cs.illinois.edu pid=237764
2026-12-07T10:35:16.260622456-06:00 [TASK_END] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=1 task=03eb457c-e88e-4521-aaf1-ac30734016c9 vm=fa26-cs425-8807.cs.illinois.edu pid=237764
2026-12-07T10:35:25.321582257-06:00 [TASK_END] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=2 task=1e64936d-8a25-47f2-92a1-83ad035c84e0 vm=fa26-cs425-8803.cs.illinois.edu pid=292699
2026-12-07T10:35:25.322396023-06:00 [TASK_END] run=ade51cec-5d8f-4937-bd64-4ddff7c27ec0 stage=1 task=7f3fbb5f-fcff-4574-af16-59483901f424 vm=fa26-cs425-8806.cs.illinois.edu pid=193324
```

## Run and Verify

Run on `8801`:

```bash
./scripts/demo_test3.sh
CONFIG_FILE=base_config.yaml ./bin/list_tasks
```

Terminate and verify:

```bash
CONFIG_FILE=base_config.yaml ./bin/terminate_run
CONFIG_FILE=base_config.yaml ./bin/final_stage_output test3_out /tmp/test3_out.csv
wc -l /tmp/test3_out.csv
grep -c 'R8-3' /tmp/test3_out.csv
head -n 10 /tmp/test3_out.csv
ls -t audit_logs/leader_*.log | head -n 1 | xargs grep -E 'AUTOSCALE_UP|AUTOSCALE_DOWN|TASK_START|TASK_END'
```
