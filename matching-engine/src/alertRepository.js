function toSafeId(value, field) {

    const id = Number(value);

    if (
        !Number.isSafeInteger(id) ||
        id <= 0
    ) {

        throw new Error(
            `Invalid or unsafe ${field}: ${value}`
        );
    }

    return id;
}

function mapAlert(row) {

    return {

        alert_id: toSafeId(
            row.id,
            "alert_id"
        ),

        user_id: toSafeId(
            row.user_id,
            "user_id"
        ),

        symbol: row.symbol,

        target_price: row.target_price,

        direction: row.direction
    };
}

async function* getActiveAlerts(
    pool,
    pageSize = 1000
) {

    if (
        !Number.isInteger(pageSize) ||
        pageSize < 1 ||
        pageSize > 10000
    ) {

        throw new Error(
            "Invalid PostgreSQL page size"
        );
    }

    const client = await pool.connect();

    let lastId = null;

    let committed = false;

    let discardClient = false;

    try {

        await client.query(
            "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
        );

        while (true) {

            const result = lastId === null

                ? await client.query(
                    `
                    SELECT
                        id::text AS id,
                        user_id::text AS user_id,
                        symbol,
                        target_price::text AS target_price,
                        direction
                    FROM alerts
                    WHERE status = 'active'
                    ORDER BY alerts.id ASC
                    LIMIT $1
                    `,
                    [pageSize]
                )

                : await client.query(
                    `
                    SELECT
                        id::text AS id,
                        user_id::text AS user_id,
                        symbol,
                        target_price::text AS target_price,
                        direction
                    FROM alerts
                    WHERE status = 'active'
                      AND alerts.id > $1::bigint
                    ORDER BY alerts.id ASC
                    LIMIT $2
                    `,
                    [lastId, pageSize]
                );

            if (result.rows.length === 0) {

                break;
            }

            for (const row of result.rows) {

                yield mapAlert(row);
            }

            lastId =
                result.rows.at(-1).id;

            if (result.rows.length < pageSize) {

                break;
            }
        }

        await client.query("COMMIT");

        committed = true;

    } finally {

        if (!committed) {

            try {

                await client.query("ROLLBACK");

            } catch {

                discardClient = true;
            }
        }

        client.release(discardClient);
    }
}

async function getAlertById(pool, alertId) {

    const id = toSafeId(alertId, "alert_id");

    const result = await pool.query(
        `
        SELECT
            id::text AS id,
            user_id::text AS user_id,
            symbol,
            target_price::text AS target_price,
            direction,
            status
        FROM alerts
        WHERE id = $1::bigint
        `,
        [String(id)]
    );

    return result.rows[0] || null;
}

module.exports = {
    mapAlert,
    getActiveAlerts,
    getAlertById
};
