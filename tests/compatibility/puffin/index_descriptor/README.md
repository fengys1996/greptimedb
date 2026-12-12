# Puffin index descriptor compatibility

`blob.json` freezes the footer entry for one described inverted index with a
whole-column timestamp and two paths on the same JSON column. Mito's
`test_puffin_index_descriptor_fixture` checks the writer and reader against it.

`old-reader.puffin` is the file used in a standalone downgrade probe with
GreptimeDB 1.4.0-alpha.0 (build `5b886ebb9f2c`). It contains the original
inverted index for a BIGINT field, compressed with Zstd, under the described
key. Padding before the footer preserves the original 10,777-byte file size
recorded in the manifest. The Rust fixture test checks the actual footer.

To repeat the reader probe with that binary, start a standalone server in an
empty temporary data directory and execute the following SQL. Generate the
single INSERT statement with this command.

```sh
python3 -c 'print("INSERT INTO descriptor_probe VALUES " + ",".join(f"({i},{i})" for i in range(512)) + ";")'
```

```sql
CREATE TABLE descriptor_probe (v BIGINT INVERTED INDEX, ts TIMESTAMP TIME INDEX);
-- Execute the generated INSERT here.
ADMIN FLUSH_TABLE('descriptor_probe');
SELECT v FROM descriptor_probe WHERE v IN (31, 377) ORDER BY v;
```

Stop the server, check that its sole SST index file is 10,777 bytes, and
replace that file in the temporary data directory with `old-reader.puffin`
under its existing name. Restart with the same directory and rerun the SELECT.
Both queries return 31 and 377. The restarted server logs
`Blob not found: greptime-inverted-index-v1` when trying to prune.
