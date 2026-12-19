from pathlib import Path
import json, sys, csv
import os
os.chdir(Path(__file__).resolve().parent)
import duckdb
from kiem_thu_tuan_1 import generate, batch, stream
d=Path('reproduced')
d.mkdir(exist_ok=True)
sql=Path('bao_cao_athena.sql').read_text()
con=duckdb.connect()
con.execute('CREATE SCHEMA report870_24110052')
for n in (1000,10000,50000):
    rows=generate(n)
    file=d/'orders.jsonl' if n==1000 else d/f'orders_{n}.jsonl'
    with file.open('w') as f:
        for i,v,day,cat,state,cents,items in rows:
            obj=dict(order_id=i,ver=v,order_day=day,category=cat,order_status=state,cents=cents,items=items,event_utc=f"{day}T{i%24:02d}:{i%60:02d}:{v:02d}Z")
            f.write(json.dumps(obj,separators=(',',':'))+'\n')
    con.execute(f"""CREATE OR REPLACE VIEW report870_24110052.raw_orders AS
    SELECT order_id, ver, cast(order_day as varchar) AS order_day, category, order_status, cents, items, event_utc
    FROM read_json_auto('{file.as_posix()}')""")
    out=con.execute(sql)
    cols=[k[0] for k in out.description]
    vals=out.fetchall()
    assert {tuple(r[:2]):r[2:6] for r in vals}==batch(rows)==stream(rows)
    print(n,len(vals),sum(r[4] for r in vals))
    with (d/f'ket_qua_{n}.csv').open('w',newline='') as f:
        w=csv.writer(f)
        w.writerow(cols)
        w.writerows(vals)
