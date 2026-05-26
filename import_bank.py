"""
import_bank.py - نسخة نهائية
يقرأ bank_row_by_row.sql ويستورد الـ 3000 record
"""
import re, urllib.request, urllib.error, json, time, sys, os

MASTER_URL   = "http://localhost:9090"
DB_NAME      = "bank"
TABLE_NAME   = "client"
SQL_FILE     = "bank_row_by_row.sql"
BATCH_REPORT = 100

def send_query(query):
    data = json.dumps({"query": query}).encode("utf-8")
    req  = urllib.request.Request(f"{MASTER_URL}/query", data=data,
                                   headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return {"success": False, "message": e.read().decode()[:120]}
    except Exception as e:
        return {"success": False, "message": str(e)}

def smart_split(s):
    """يقسم على الفاصلة بس لو مش جوة quotes"""
    result, current, in_quote = [], "", False
    for ch in s:
        if ch == "'" and not in_quote:
            in_quote = True; current += ch
        elif ch == "'" and in_quote:
            in_quote = False; current += ch
        elif ch == "," and not in_quote:
            result.append(current.strip()); current = ""
        else:
            current += ch
    if current.strip():
        result.append(current.strip())
    return result

def parse_insert(line):
    cols_m = re.search(r'INSERT INTO \w+ \(([^)]+)\)', line, re.IGNORECASE)
    vals_m = re.search(r'VALUES \((.+)\);?\s*(?:--.*)?$', line, re.IGNORECASE)
    if not cols_m or not vals_m:
        return None
    cols = [c.strip() for c in cols_m.group(1).split(",")]
    vals = smart_split(vals_m.group(1))
    if len(cols) != len(vals):
        return None
    result = {}
    for col, val in zip(cols, vals):
        val = val.strip()
        if val.startswith("'") and val.endswith("'"):
            val = val[1:-1]
        if val.upper() == "NULL":
            val = ""
        # شيل اي single quote جوة القيمة عشان متكسرش الـ parser
        val = val.replace("'", "")
        result[col] = val
    return result

def build_query(data):
    """يبني INSERT بصيغة المشروع مع quotes حوالين كل value"""
    pairs = ", ".join(f"{k}='{v}'" for k, v in data.items())
    return f"INSERT INTO {DB_NAME}.{TABLE_NAME} ({pairs})"

def main():
    print("=" * 55)
    print("  DistributedDB — Bank Importer (Final)")
    print("=" * 55)

    print(f"\n[1/4] Checking master...")
    try:
        with urllib.request.urlopen(f"{MASTER_URL}/health", timeout=5) as r:
            info = json.loads(r.read())
            print(f"      ✓ Master: {info.get('node_id','?')}")
    except Exception as e:
        print(f"      ✗ {e}"); sys.exit(1)

    print(f"\n[2/4] Creating database '{DB_NAME}'...")
    r = send_query(f"CREATE DATABASE {DB_NAME}")
    print(f"      {'✓' if r.get('success') or 'exists' in r.get('message','') else '!'} {r.get('message','')}")

    print(f"\n[3/4] Creating table '{TABLE_NAME}'...")
    r = send_query(
        f"CREATE TABLE {DB_NAME}.{TABLE_NAME} "
        f"(name:string, national_id:string, phone:string, email:string, "
        f"gender:string, birth_date:string, city:string, address:string, "
        f"account_type:string, balance:string, created_at:string)"
    )
    print(f"      {'✓' if r.get('success') or 'exists' in r.get('message','') else '!'} {r.get('message','')}")

    print(f"\n[4/4] Importing '{SQL_FILE}'...")
    sql_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), SQL_FILE)
    if not os.path.exists(sql_path):
        print(f"      ✗ File not found"); sys.exit(1)

    inserted = errors = skipped = 0
    t0 = time.time()

    with open(sql_path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line.upper().startswith("INSERT INTO"):
                continue
            data = parse_insert(line)
            if not data:
                skipped += 1; continue
            result = send_query(build_query(data))
            if result.get("success"):
                inserted += 1
            else:
                errors += 1
                if errors <= 3:
                    print(f"      ⚠ {result.get('message','')[:100]}")
            total = inserted + errors
            if total % BATCH_REPORT == 0:
                rate = total / (time.time() - t0)
                print(f"      → {total:4d} | {inserted:4d} ok | {errors} err | {rate:.0f} rec/s")

    print(f"\n{'='*55}")
    print(f"  {'✅' if errors==0 else '⚠️'} Done! Inserted={inserted:,} Errors={errors} Time={time.time()-t0:.1f}s")
    print(f"  Open: {MASTER_URL}  →  SELECT * FROM {DB_NAME}.{TABLE_NAME}")

if __name__ == "__main__":
    main()
