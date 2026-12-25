// The functions in Hyper: SQL on the hyperdb-wasm of the SDK, which installs the extension like an application does.

export default ({ sql, server, assertEqual }) => {
    for (const name of ['snowflake_arrow', 'snowflake_jsonv2']) {
        const query = statement =>
            `${name}('${statement}', '${server}', 'JANE', 'the-access-token', NULL, 'LAKE', 'SALES')`;

        describe(`${name} in Hyper`, () => {
            it('queries a table', async () => {
                const { columns, rows } = await sql(`
                    SELECT "ID"::bigint AS id, "PRICE"::text AS price
                    FROM ${query('SELECT ID, PRICE FROM ORDERS')}
                    ORDER BY 1`);
                assertEqual(columns, ['id', 'price'], 'the columns');
                assertEqual(rows, [['1', '9.99'], ['2', '0.50'], ['3', null]], 'the rows');
            });

            it('reads every row of a large result', async () => {
                const { rows } = await sql(`
                    SELECT count(*), sum("N"::bigint)
                    FROM ${query('SELECT SEQ4() AS N FROM TABLE(GENERATOR(ROWCOUNT => 100000))')}`);
                assertEqual(rows, [['100000', '4999950000']], 'every number once');
            });
        });
    }
};
