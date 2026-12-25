import os

import psycopg2

PG = dict(
    host=os.getenv("PG_HOST", "localhost"),
    port=int(os.getenv("PG_PORT", "5432")),
    dbname=os.getenv("PG_DB", "social"),
    user=os.getenv("PG_USER", "bigdata"),
    password=os.getenv("PG_PASSWORD", "bigdata"),
)


def write_hashtag_batch(df, batch_id):
    rows = sorted(df.collect(), key=lambda r: (r["window_start"], r["hashtag"]))
    if not rows:
        return

    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            for r in rows:
                ws = r["window_start"]
                tag = r["hashtag"]
                src = r["source"]
                cnt = int(r["count"])

                cur.execute(
                    "SELECT COALESCE(SUM(count), 0) FROM hashtag_counts "
                    "WHERE source = %s AND hashtag = %s AND window_start < %s "
                    "AND window_start >= %s - interval '10 minutes'",
                    (src, tag, ws, ws),
                )
                avg = float(cur.fetchone()[0]) / 10.0

                cur.execute(
                    "INSERT INTO hashtag_counts (window_start, source, hashtag, count) "
                    "VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (window_start, source, hashtag) "
                    "DO UPDATE SET count = EXCLUDED.count",
                    (ws, src, tag, cnt),
                )

                is_trend = cnt > 3 * avg and cnt > 20
                cur.execute(
                    "INSERT INTO trends (window_start, source, hashtag, count, is_trending) "
                    "VALUES (%s, %s, %s, %s, %s) "
                    "ON CONFLICT (window_start, source, hashtag) "
                    "DO UPDATE SET count = EXCLUDED.count, "
                    "is_trending = EXCLUDED.is_trending",
                    (ws, src, tag, cnt, is_trend),
                )
                print(
                    f"[batch {batch_id}] {ws} {src} {tag} count={cnt} "
                    f"moy10={avg:.1f} tendance={is_trend}"
                )
    finally:
        conn.close()


def write_sentiment_batch(df, batch_id):
    rows = sorted(df.collect(), key=lambda r: r["window_start"])
    if not rows:
        return

    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            for r in rows:
                cur.execute(
                    "INSERT INTO sentiment_by_window "
                    "(window_start, positifs, negatifs, neutres) "
                    "VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (window_start) DO UPDATE SET "
                    "positifs = EXCLUDED.positifs, "
                    "negatifs = EXCLUDED.negatifs, "
                    "neutres = EXCLUDED.neutres",
                    (
                        r["window_start"],
                        int(r["positifs"]),
                        int(r["negatifs"]),
                        int(r["neutres"]),
                    ),
                )
                print(f"[batch {batch_id}] sentiment {r['window_start']}")
    finally:
        conn.close()