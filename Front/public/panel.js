const $ = id => document.getElementById(id);
const recursos = {ws: 'Estaciones', fo: 'Operarios', riegos: 'Riegos', alertas: 'Alertas', auditoria: 'Auditoría'};
const datos = {};
const formatoNum = new Intl.NumberFormat('es-ES', {maximumFractionDigits: 2});
const formatoHora = new Intl.DateTimeFormat('es-ES', {dateStyle: 'short', timeStyle: 'medium'});
const condiciones = {
  Clear: 'Despejado', Clouds: 'Nuboso', Rain: 'Lluvia', Drizzle: 'Llovizna',
  Snow: 'Nieve', Thunderstorm: 'Tormenta', Mist: 'Bruma', Fog: 'Niebla',
};

function esc(valor) {
  return String(valor ?? '').replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));
}

function num(n) {
  return Number.isFinite(n) ? formatoNum.format(n) : '—';
}

function fecha(valor) {
  const d = new Date(valor);
  return valor && Number.isFinite(d.getTime()) ? formatoHora.format(d) : '—';
}

function html(id, contenido) {
  const elemento = $(id);
  if (elemento.dataset.contenido === contenido) return;
  elemento.dataset.contenido = contenido;
  elemento.innerHTML = contenido;
}

function etiqueta(texto, color = '') {
  return `<span class="etiqueta ${color}">${esc(texto)}</span>`;
}

function estadoWS(e) {
  if (e.clave_revocada) return etiqueta('Clave revocada');
  if (e.estado === 'FUERA_SERVICIO' && e.alerta_clima) return etiqueta('Parada por clima');
  const estados = {
    DISPONIBLE: ['Disponible', 'ok'], REGANDO: ['Regando', 'info'],
    FUERA_SERVICIO: ['Fuera de servicio', 'avisar'], FUGA: ['Fuga', 'alerta'],
    DESCONECTADA: ['Desconectada', ''],
  };
  return etiqueta(...(estados[e.estado] || [e.estado || '—']));
}

function pintarEstaciones(estaciones) {
  $('total-ws').textContent = estaciones.filter(e => e.estado === 'DISPONIBLE').length;
  html('estaciones', estaciones.length ? estaciones.map(e => {
    const clima = e.lectura_clima;
    return `<tr>
      <th scope="row">${esc(e.id)}<small>${esc(e.ciudad)}</small></th>
      <td>${estadoWS(e)}</td>
      <td>${e.registrada ? 'Registrada' : 'Pendiente'}</td>
      <td>${e.autenticada ? 'Autenticada' : 'Pendiente'}</td>
      <td>${e.token_activo ? etiqueta('Activa', 'ok') : etiqueta('Inactiva')}</td>
      <td>${clima ? `<strong>${num(clima.temp)} °C</strong> · ${esc(condiciones[clima.condicion] ?? clima.condicion)}
        <small>${esc(clima.ciudad)}${e.alerta_clima ? ' · Alerta activa' : ''}</small>` : 'Sin lectura'}</td>
      <td><button type="button" class="peligro" data-revocar="${esc(e.id)}" ${e.token_activo ? '' : 'disabled'}>Revocar clave</button></td>
    </tr>`;
  }).join('') : '<tr><td colspan="7">No hay estaciones registradas.</td></tr>');
}

function filaAlerta(a) {
  return `<li><strong>${esc(a.ws_id)}</strong> · ${esc(a.ciudad)} · ${num(a.temp)} °C
    <small>${a.alerta ? a.lluvia ? 'Lluvia' : 'Alerta meteorológica' : 'Alerta cancelada'} · ${fecha(a.fecha)}</small></li>`;
}

function detalleEvento(params) {
  if (!params) return '—';
  let detalle = params;
  if (typeof params === 'string') {
    try { detalle = JSON.parse(params); } catch { return esc(params); }
  }
  return detalle && typeof detalle === 'object'
    ? Object.entries(detalle).map(([k, v]) => `${esc(k.replaceAll('_', ' '))}: ${esc(v)}`).join(' · ') || '—'
    : esc(detalle);
}

function pintar() {
  if (datos.ws) pintarEstaciones(datos.ws);
  if (datos.fo) {
    $('total-fo').textContent = datos.fo.length;
    html('operarios', datos.fo.map(o => `<li><strong>${esc(o.id)}</strong> · ${esc(o.nombre)}</li>`).join('')
      || '<li>Sin operarios conectados.</li>');
  }
  if (datos.riegos) {
    $('total-riegos').textContent = datos.riegos.length;
    html('riegos', datos.riegos.map(r => `<li><strong>${esc(r.ws_id)}</strong> · ${esc(r.operario_id)}
      <small>${num(r.caudal)} L/min · ${num(r.volumen)} L · ${num(r.segundos)} de ${num(r.duracion)} s</small>
      ${r.duracion > 0 ? `<progress value="${Number(r.segundos) || 0}" max="${Number(r.duracion)}" aria-label="Progreso del riego"></progress>` : ''}
      </li>`).join('') || '<li>Sin riegos en curso.</li>');
  }
  if (datos.alertas) {
    $('total-alertas').textContent = datos.alertas.activas.length;
    html('alertas', datos.alertas.activas.map(filaAlerta).join('') || '<li>Sin alertas activas.</li>');
    html('historial', datos.alertas.historial.slice(0, 20).map(filaAlerta).join('') || '<li>Sin avisos registrados.</li>');
  }
  if (datos.auditoria) {
    html('auditoria', datos.auditoria.map(a => `<tr><td>${fecha(a.fecha)}</td>
      <td>${etiqueta(String(a.accion ?? '—').replaceAll('_', ' '), /ERROR|KO|DENEGADO|FUGA/.test(a.accion) ? 'alerta' : '')}</td>
      <td>${esc(a.quien)}${a.ip ? `<small>${esc(a.ip)}</small>` : ''}</td>
      <td>${detalleEvento(a.params)}</td></tr>`).join('') || '<tr><td colspan="4">Sin eventos de auditoría.</td></tr>');
  }
}

async function consultar(recurso) {
  try {
    const respuesta = await fetch(`/api/${recurso}`, {cache: 'no-store', signal: AbortSignal.timeout(5000)});
    const contenido = await respuesta.json();
    if (!respuesta.ok) throw new Error(contenido.error || 'Consulta fallida.');
    const valido = recurso === 'alertas'
      ? Array.isArray(contenido?.activas) && Array.isArray(contenido?.historial)
      : Array.isArray(contenido);
    if (!valido) throw new Error('Respuesta inválida.');
    datos[recurso] = contenido;
    return '';
  } catch (error) {
    return `${recursos[recurso]}: ${error.message}${datos[recurso] ? ' Se muestran los últimos datos recibidos.' : ''}`;
  }
}

let consultando = false;
let proximaConsulta;

async function actualizar() {
  if (consultando) return;
  clearTimeout(proximaConsulta);
  consultando = true;
  const inicio = Date.now();
  try {
    const errores = (await Promise.all(Object.keys(recursos).map(consultar))).filter(Boolean);
    const todos = Object.keys(recursos).length;
    $('conexion').textContent = errores.length === todos ? 'API_Central sin conexión'
      : errores.length ? 'Conexión parcial' : 'API_Central conectada';
    $('conexion').parentElement.dataset.estado = errores.length ? '' : 'ok';
    $('errores').hidden = !errores.length;
    $('errores').textContent = errores.join(' ');
    if (errores.length !== todos) $('ultima').textContent = `Actualizado ${fecha(Date.now())}`;
    pintar();
  } finally {
    consultando = false;
    proximaConsulta = setTimeout(actualizar, Math.max(0, 2000 - (Date.now() - inicio)));
  }
}

const dialogo = $('dialogo-revocar');
let estacionElegida;
let enviando = false;
let ocultarMensaje;

$('estaciones').addEventListener('click', evento => {
  const boton = evento.target.closest('[data-revocar]');
  if (!boton || boton.disabled) return;
  estacionElegida = boton.dataset.revocar;
  $('revocar-estacion').textContent = estacionElegida;
  $('revocar-error').hidden = true;
  dialogo.showModal();
  $('token').focus();
});
$('cancelar').addEventListener('click', () => dialogo.close());
dialogo.addEventListener('cancel', evento => { if (enviando) evento.preventDefault(); });
dialogo.addEventListener('close', () => { $('token').value = ''; });

$('form-revocar').addEventListener('submit', async evento => {
  evento.preventDefault();
  if (enviando) return;
  enviando = true;
  $('confirmar').disabled = $('cancelar').disabled = true;
  $('revocar-error').hidden = true;
  try {
    const respuesta = await fetch(`/api/ws/${encodeURIComponent(estacionElegida)}/clave`, {
      method: 'DELETE', headers: {Authorization: `Bearer ${$('token').value.trim()}`},
    });
    const contenido = await respuesta.json();
    if (!respuesta.ok || !contenido.ok) throw new Error(contenido.error || 'No se pudo revocar la clave.');
    dialogo.close();
    const mensaje = $('mensaje');
    mensaje.textContent = `Clave de ${estacionElegida} revocada.`;
    mensaje.hidden = false;
    clearTimeout(ocultarMensaje);
    ocultarMensaje = setTimeout(() => { mensaje.hidden = true; }, 4000);
    actualizar();
  } catch (error) {
    $('revocar-error').textContent = error.message;
    $('revocar-error').hidden = false;
  } finally {
    enviando = false;
    $('confirmar').disabled = $('cancelar').disabled = false;
  }
});

actualizar();
