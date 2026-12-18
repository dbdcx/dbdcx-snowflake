// Both table functions in a browser against fakesnow: the extension runs on the browser test host of the SDK, each instance in a
// Web Worker, and its requests are sent with fetch. The same queries as natively (tests/cases.rs, tests/fakesnow.rs).

export default ({ run, server, assert, assertEqual }) => {
    // sql, account_url, user, token, warehouse, database, schema
    const query = (sql, { database = null, schema = null } = {}) =>
        run({
            name: 'snowflake_arrow',
            arguments: [sql, server, 'JANE', 'the-access-token', null, database, schema],
        });

    const failure = async promise => {
        try {
            await promise;
        } catch (error) {
            return error.message;
        }
        throw new Error('the query did not fail');
    };

    describe('query against fakesnow', () => {
        it('queries a table in the context of the arguments', async () => {
            const sql = 'SELECT ID, PRICE FROM ORDERS ORDER BY ID';
            const result = await query(sql, { database: 'LAKE', schema: 'SALES' });
            assertEqual(result.columns, ['ID', 'PRICE'], 'the columns are known when the query is planned');
            assertEqual(result.rows, [['1', '9.99'], ['2', '0.50'], ['3', null]], 'the rows of the table');
            assertEqual(result.liveRequests, 0, 'the extension dropped every request');
        });

        it('queries a table with JSONv2 in the browser', async () => {
            const result = await run({
                name: 'snowflake_jsonv2',
                arguments: ['SELECT ID, PRICE FROM ORDERS ORDER BY ID', server, 'JANE',
                    'the-access-token', null, 'LAKE', 'SALES'],
            });
            assertEqual(result.columns, ['ID', 'PRICE'], 'the SQL API column names');
            assertEqual(result.rows, [['1', '9.99'], ['2', '0.50'], ['3', null]], 'decimal values and NULL');
            assertEqual(result.liveRequests, 0, 'all requests were dropped');
        });

        it('keeps the types', async () => {
            const columns = {
                N: ['-1234.56::NUMBER(10, 2)', '-1234.56'],
                F: ['0.5::FLOAT', '0.5'],
                B: ['TRUE', 'true'],
                S: ["'Zoë'::VARCHAR", 'Zoë'],
                BIN: ["TO_BINARY('00FF', 'HEX')", '00ff'],
                D: ["'2020-01-01'::DATE", '2020-01-01'],
                T: ["'01:02:03.5'::TIME", '01:02:03.500'],
                NTZ: ["'1969-12-31 23:59:59.25'::TIMESTAMP_NTZ", '1969-12-31T23:59:59.250'],
                TZ: ["'2020-01-01 00:00:00.5 +00:00'::TIMESTAMP_TZ", '2020-01-01T00:00:00.500Z'],
                NOTHING: ['NULL::NUMBER(10, 2)', null],
            };
            const select = Object.entries(columns).map(([name, [value]]) => `${value} AS ${name}`);
            const result = await query(`SELECT ${select.join(', ')}`);
            assertEqual(result.columns, Object.keys(columns), 'the columns');
            assertEqual(result.rows, [Object.values(columns).map(([, text]) => text)], 'the values');
        });

        it('returns every row of a large result once', async () => {
            const result = await query('SELECT SEQ4() AS N FROM TABLE(GENERATOR(ROWCOUNT => 100000))');
            const numbers = result.rows.map(([n]) => Number(n)).sort((a, b) => a - b);
            assert(numbers.length === 100_000 && numbers.every((n, index) => n === index), 'the numbers from 0');
            assert(result.outputs.length > 1, 'in several outputs');
        });

        it('has no rows for an empty result', async () => {
            const result = await query('SELECT 1 AS N WHERE FALSE');
            assertEqual([result.columns, result.rows], [['N'], []], 'only columns');
        });

        it('reports the errors of Snowflake', async () => {
            const missing = await failure(query('SELECT * FROM LAKE.SALES.MISSING'));
            assert(missing.includes('Snowflake error 002003') && missing.includes('MISSING'), missing);
            const other = await failure(query('SHOW TABLES'));
            assert(other.includes('only SELECT statements'), other);
        });
    });
};
