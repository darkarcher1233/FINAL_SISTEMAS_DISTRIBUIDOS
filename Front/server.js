const express = require('express');
const path = require('node:path');

const consultas = {
  ws: '/api/ws',
  fo: '/api/fo',
  riegos: '/api/riegos',
  alertas: '/api/alertas?n=20',
  auditoria: '/api/auditoria?n=50',
};

function crearApp(direccion) {
  const api = new URL(direccion);
  if (!['http:', 'https:'].includes(api.protocol) || api.username || api.password) {
    throw new Error('API_URL debe ser una dirección HTTP o HTTPS');
  }
  const app = express();
  app.disable('x-powered-by');
  app.use('/api', (_req, res, next) => {
    res.set('Cache-Control', 'no-store');
    next();
  });

  async function reenviar(res, ruta, opciones = {}) {
    try {
      const respuesta = await fetch(new URL(ruta, api), {
        ...opciones,
        redirect: 'error',
        signal: AbortSignal.timeout(4000),
      });
      return res.status(respuesta.status).json(await respuesta.json());
    } catch {
      return res.status(502).json({error: 'API_Central no ha dado una respuesta válida.'});
    }
  }

  app.get('/api/:consulta', (req, res) => {
    const consulta = req.params.consulta;
    if (!Object.hasOwn(consultas, consulta)) return res.status(404).json({error: 'Consulta desconocida.'});
    return reenviar(res, consultas[consulta]);
  });

  app.delete('/api/ws/:wsId/clave', (req, res) => reenviar(
    res, `/api/ws/${encodeURIComponent(req.params.wsId)}/clave`, {
      method: 'DELETE',
      headers: {Authorization: req.get('Authorization') || ''},
    }
  ));

  app.get('/health', (_req, res) => res.json({ok: true}));
  app.use(express.static(path.join(__dirname, 'public')));
  return app;
}

if (require.main === module) {
  const puerto = Number(process.env.PORT || 3000);
  crearApp(process.env.API_URL || 'http://127.0.0.1:5000').listen(puerto, '0.0.0.0', () => {
    console.log(`Front WaterManagement en http://localhost:${puerto}`);
  });
}

module.exports = {crearApp};
