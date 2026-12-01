// Node.js smoke test (mysql2: query and prepared execute) against the proxy.
//   docker run --rm --network host -v $PWD/test/drivers:/t -w /tmp node:22 \
//     sh -c 'npm i -s mysql2 >/dev/null && cp /t/smoke.mjs . && node smoke.mjs'
import mysql from 'mysql2/promise';

const host = process.env.BM_HOST || '127.0.0.1';
let failures = 0;
const check = (name, got, want) => {
  const g = JSON.stringify(got), w = JSON.stringify(want);
  if (g !== w) { failures++; console.log(`FAIL ${name}: got ${g}, want ${w}`); } else console.log(`ok   ${name}`);
};

const be = await mysql.createConnection({ host, port: 13306, user: 'root', password: 'root', database: 'app' });
await be.query('DROP TABLE IF EXISTS node_item');
await be.query("DELETE FROM _bm_tables WHERE name = 'node_item'");
await be.query('CREATE TABLE node_item (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(50) NOT NULL, tags JSON, amount DECIMAL(8,2))');
await be.query('UPDATE _bm_catalog SET version = version + 1');
await be.end();
await new Promise(r => setTimeout(r, 2000));

const branch = `node_${Math.floor(Math.random() * 2 ** 30)}`;
const admin = await mysql.createConnection({ host, port: 3307, user: 'app', password: 'app', database: 'app' });
await admin.query('BRANCH MANAGE node_item');
await admin.query("INSERT INTO node_item (name) VALUES ('base')");
await admin.query(`BRANCH CREATE ${branch}`);

const c = await mysql.createConnection({ host, port: 3307, user: `app+${branch}`, password: 'app', database: 'app' });
const [ins] = await c.execute('INSERT INTO node_item (name, tags, amount) VALUES (?, ?, ?)', ['n1', JSON.stringify({ a: [1, 2] }), '3.50']);
check('insertId', ins.insertId > 0, true);
const [rows] = await c.execute('SELECT name, tags, amount FROM node_item WHERE name = ?', ['n1']);
check('json', rows[0].tags, { a: [1, 2] });
check('decimal', rows[0].amount, '3.50');
await c.beginTransaction();
await c.query("UPDATE node_item SET name = 'changed'");
await c.rollback();
const [after] = await c.query('SELECT name FROM node_item ORDER BY id');
check('rollback', after.map(r => r.name), ['base', 'n1']);
const [base] = await admin.query('SELECT COUNT(*) AS n FROM node_item');
check('root untouched', base[0].n, 1);
await c.end(); await admin.end();
if (failures) { console.log(`${failures} failure(s)`); process.exit(1); }
console.log('all Node checks passed');
