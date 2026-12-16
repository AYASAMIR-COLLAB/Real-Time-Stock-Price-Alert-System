const { Pool } = require("pg");

function createPostgresPool(max = 4) {

    const required = [
        "DB_HOST",
        "DB_DATABASE",
        "DB_USERNAME",
        "DB_PASSWORD"
    ];

    for (const name of required) {

        if (!process.env[name]) {

            throw new Error(
                `Missing PostgreSQL configuration: ${name}`
            );
        }
    }

    const port = Number(
        process.env.DB_PORT || 5432
    );

    if (
        !Number.isInteger(port) ||
        port < 1 ||
        port > 65535
    ) {

        throw new Error(
            "Invalid PostgreSQL port"
        );
    }

    const pool = new Pool({

        host: process.env.DB_HOST,

        port,

        database: process.env.DB_DATABASE,

        user: process.env.DB_USERNAME,

        password: process.env.DB_PASSWORD,

        max,

        connectionTimeoutMillis: 5000,

        idleTimeoutMillis: 30000
    });

    pool.on("error", error => {

        console.error(
            "PostgreSQL Pool Error:",
            error.message
        );
    });

    return pool;
}

async function checkPostgresConnection(pool) {

    const result = await pool.query(
        "SELECT current_database() AS database"
    );

    console.log(
        `Connected to PostgreSQL: ${result.rows[0].database}`
    );

    return result.rows[0].database;
}

module.exports = {
    createPostgresPool,
    checkPostgresConnection
};
