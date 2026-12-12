const assert = require('node:assert/strict');
const http = require('node:http');
const {once} = require('node:events');
const {test} = require('node:test');
const {crearApp} = require('../server');

async function iniciar(servidor) {
  servidor.listen(0, '127.0.0.1');
  await once(servidor, 'listening');
  return `http://127.0.0.1:${servidor.address().port}`;
}

test('el panel sirve y reenvía consultas y revocaciones a API_Central', async t => {
  const llamadas = [];
  const api = http.createServer((req, res) => {
    llamadas.push([req.method, req.url, req.headers.authorization]);
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify(req.method === 'DELETE' ? {ok: true} : []));
  });
  const app = http.createServer(crearApp(await iniciar(api)));
  t.after(() => api.close());
  const front = await iniciar(app);
  t.after(() => app.close());

  const pagina = await fetch(front + '/');
  assert.equal(pagina.status, 200);
  assert.match(await pagina.text(), /Central de riego/);
  for (const consulta of ['ws', 'fo', 'riegos', 'alertas', 'auditoria']) {
    const respuesta = await fetch(front + '/api/' + consulta);
    assert.deepEqual(await respuesta.json(), []);
  }
  const revocacion = await fetch(front + '/api/ws/WS%201/clave', {
    method: 'DELETE', headers: {Authorization: 'Bearer prueba'},
  });
  assert.deepEqual(await revocacion.json(), {ok: true});
  assert.equal((await fetch(front + '/api/no-permitido')).status, 404);
  assert.deepEqual(llamadas, [
    ['GET', '/api/ws', undefined],
    ['GET', '/api/fo', undefined],
    ['GET', '/api/riegos', undefined],
    ['GET', '/api/alertas?n=20', undefined],
    ['GET', '/api/auditoria?n=50', undefined],
    ['DELETE', '/api/ws/WS%201/clave', 'Bearer prueba'],
  ]);
});
