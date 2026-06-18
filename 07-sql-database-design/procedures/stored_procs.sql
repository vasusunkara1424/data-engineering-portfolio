-- ============================================================
-- Stored Procedures — Data Engineering Patterns
-- Roles: Database Engineer, SQL Developer
-- ============================================================

-- 1. Incremental load procedure with deduplication
CREATE OR REPLACE PROCEDURE oltp.incremental_load_orders(
    p_source_schema TEXT,
    p_source_table  TEXT,
    p_watermark     TIMESTAMP DEFAULT NULL
)
LANGUAGE plpgsql AS $$
DECLARE
    v_last_watermark TIMESTAMP;
    v_rows_inserted  INTEGER := 0;
    v_rows_updated   INTEGER := 0;
BEGIN
    -- Determine watermark
    v_last_watermark := COALESCE(p_watermark, (
        SELECT MAX(created_at) FROM oltp.orders
    ), '1900-01-01'::TIMESTAMP);

    RAISE NOTICE 'Incremental load from watermark: %', v_last_watermark;

    -- Upsert new/changed records
    WITH source AS (
        SELECT * FROM oltp.orders  -- replace with dynamic SQL in real implementation
        WHERE created_at > v_last_watermark
    ),
    upserted AS (
        INSERT INTO oltp.orders (order_id, customer_id, status, total, ordered_at)
        SELECT order_id, customer_id, status, total, ordered_at FROM source
        ON CONFLICT (order_id)
        DO UPDATE SET
            status     = EXCLUDED.status,
            total      = EXCLUDED.total,
            updated_at = CURRENT_TIMESTAMP
        WHERE oltp.orders.status != EXCLUDED.status
           OR oltp.orders.total  != EXCLUDED.total
        RETURNING xmax  -- 0 = insert, non-zero = update
    )
    SELECT
        COUNT(*) FILTER (WHERE xmax = 0)    INTO v_rows_inserted,
        COUNT(*) FILTER (WHERE xmax != 0)   INTO v_rows_updated  -- simplified; real impl uses separate CTEs
    FROM upserted;

    RAISE NOTICE 'Inserted: %, Updated: %', v_rows_inserted, v_rows_updated;
    COMMIT;

EXCEPTION WHEN OTHERS THEN
    ROLLBACK;
    RAISE EXCEPTION 'incremental_load_orders failed: %', SQLERRM;
END;
$$;


-- 2. Data quality check procedure
CREATE OR REPLACE FUNCTION oltp.run_data_quality_checks(p_table_schema TEXT, p_table_name TEXT)
RETURNS TABLE (check_name TEXT, status TEXT, details TEXT)
LANGUAGE plpgsql AS $$
DECLARE
    v_null_pks   INTEGER;
    v_duplicates INTEGER;
    v_row_count  BIGINT;
BEGIN
    -- Row count
    EXECUTE FORMAT('SELECT COUNT(*) FROM %I.%I', p_table_schema, p_table_name) INTO v_row_count;
    RETURN QUERY SELECT 'row_count'::TEXT, 'PASS'::TEXT, FORMAT('Count: %s', v_row_count)::TEXT;

    -- Null primary keys (assuming column named *_id)
    EXECUTE FORMAT(
        'SELECT COUNT(*) FROM %I.%I WHERE order_id IS NULL',
        p_table_schema, p_table_name
    ) INTO v_null_pks;
    RETURN QUERY SELECT
        'null_primary_keys'::TEXT,
        CASE WHEN v_null_pks = 0 THEN 'PASS' ELSE 'FAIL' END::TEXT,
        FORMAT('Null PKs: %s', v_null_pks)::TEXT;

    -- Duplicate PKs
    EXECUTE FORMAT(
        'SELECT COUNT(*) FROM (SELECT order_id, COUNT(*) FROM %I.%I GROUP BY 1 HAVING COUNT(*) > 1) t',
        p_table_schema, p_table_name
    ) INTO v_duplicates;
    RETURN QUERY SELECT
        'duplicate_pks'::TEXT,
        CASE WHEN v_duplicates = 0 THEN 'PASS' ELSE 'FAIL' END::TEXT,
        FORMAT('Duplicate PKs: %s', v_duplicates)::TEXT;
END;
$$;
