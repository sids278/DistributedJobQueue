'use strict'

const MAX_WORKERS = 4
const MAX_JOBS = 40 // unfinished or dead, to keep the board readable
const SHOW_DONE = 8
const HINT =
  'Good jobs succeed. Flaky jobs fail about half the time. Failing jobs always fail and die after 3 attempts. Select a job to see its history.'

const $ = (id) => document.getElementById(id)
const jobs = new Map() // id -> job
const workers = new Map() // name -> { name, crashed, el, ... }
const totals = { added: 0, done: 0, retries: 0, reclaimed: 0, replayed: 0 }
const calm = matchMedia('(prefers-reduced-motion: reduce)')
let seq = 0
let openJob = null

function make(tag, className, text) {
  const el = document.createElement(tag)
  if (className) el.className = className
  if (text) el.textContent = text
  return el
}

function getJob(e) {
  let job = jobs.get(e.jobId)
  if (!job) {
    job = { id: e.jobId, name: `#${++totals.added}`, type: e.type, history: [] }
    job.el = make('li', `job ${e.type}`)
    job.open = make('button', 'open')
    job.open.append(make('b', '', job.name), ` ${e.type} `, (job.note = make('small')))
    job.open.onclick = () => showDetail(job)
    job.replay = make('button', 'btn small', 'Replay')
    job.replay.setAttribute('aria-label', `Replay job ${job.name}`)
    job.replay.onclick = () => queue.replay(job.id)
    job.el.append(job.open, job.replay)
    jobs.set(e.jobId, job)
  }
  return job
}

function getWorker(name) {
  let w = workers.get(name)
  if (!w) {
    w = { name, crashed: false, el: make('li', 'worker') }
    w.title = make('span', 'name', name)
    w.slot = make('ul')
    w.slot.dataset.empty = 'Idle'
    w.button = make('button', 'btn small danger', 'Crash')
    w.button.setAttribute('aria-label', `Crash ${name}`)
    w.button.onclick = () => queue.crash(name)
    w.el.append(w.title, w.button, w.slot)
    workers.set(name, w)
  }
  return w
}

const secs = (ms) => `${(Math.max(0, ms) / 1000).toFixed(1)}s`

// Each handler updates the job and returns the line to show in the log.
const on = {
  enqueued: (job) => ((job.state = 'ready'), `${job.name} added`),
  ready: (job) => ((job.state = 'ready'), `${job.name} is ready to try again`),
  started: (job, e) => ((job.state = 'running'), `${e.worker} started ${job.name}, attempt ${e.attempt + 1} of ${e.maxAttempts}`),
  reclaimed(job, e) {
    const from = job.worker
    job.state = 'running'
    totals.reclaimed++
    return `${e.worker} reclaimed ${job.name} from ${from}`
  },
  done(job, e) {
    job.state = 'done'
    totals.done++
    return `${e.worker} finished ${job.name}`
  },
  retry(job, e) {
    job.state = 'retry'
    totals.retries++
    return `${job.name} failed (${reason(e)}), retry in ${secs(e.due - Date.now())}`
  },
  dead: (job, e) => ((job.state = 'dead'), `${job.name} is dead after ${e.attempt} attempts (${reason(e)})`),
  replayed(job) {
    job.state = 'ready'
    totals.replayed++
    return `${job.name} replayed with fresh attempts`
  },
}

const reason = (e) => (e.error.includes('lease expired') ? 'its worker stopped responding' : e.error)
const ANNOUNCE = new Set(['crashed', 'reclaimed', 'dead', 'replayed', 'worker'])

window.onQueueEvent = (json) => {
  const e = JSON.parse(json)
  let line
  if (e.kind === 'worker') {
    getWorker(e.worker)
    line = `${e.worker} joined`
  } else if (e.kind === 'crashed') {
    getWorker(e.worker).crashed = true
    const held = [...jobs.values()].find((j) => j.state === 'running' && j.worker === e.worker)
    line = held ? `${e.worker} crashed while running ${held.name}` : `${e.worker} crashed while idle`
  } else {
    const job = getJob(e)
    line = on[e.kind](job, e)
    job.worker = e.worker
    job.attempt = e.attempt
    job.max = e.maxAttempts
    job.due = e.due
    job.error = e.error && reason(e)
    job.seq = ++seq
    job.history.push(line)
    // A worker can take a job at the moment it crashes.
    if (job.state === 'running' && !workers.has(e.worker)) getWorker(e.worker).crashed = true
  }
  $('log').prepend(make('li', `log-${e.kind}`, line))
  if ($('log').children.length > 30) $('log').lastChild.remove()
  if (ANNOUNCE.has(e.kind)) $('status').textContent = line
  schedule()
}

let scheduled = false
function schedule() {
  if (scheduled) return
  scheduled = true
  requestAnimationFrame(() => {
    scheduled = false
    render()
  })
}

// Put exactly these elements in the list, moving as few as possible.
function fill(list, els) {
  els.forEach((el, i) => {
    if (list.children[i] !== el) list.insertBefore(el, list.children[i] ?? null)
  })
  while (list.children.length > els.length) list.lastChild.remove()
}

function render() {
  const focused = document.activeElement
  const all = [...jobs.values()].sort((a, b) => a.seq - b.seq)
  const before = new Map(all.filter((j) => j.el.isConnected).map((j) => [j, j.el.getBoundingClientRect()]))
  const by = (state) => all.filter((j) => j.state === state)

  const running = by('running')
  for (const w of workers.values()) {
    const held = running.filter((j) => j.worker === w.name)
    if (w.crashed && !held.length) {
      workers.delete(w.name)
      continue
    }
    w.el.classList.toggle('crashed', w.crashed)
    w.title.textContent = w.crashed ? `${w.name} (crashed)` : w.name
    w.button.hidden = w.crashed
    fill(w.slot, held.map((j) => j.el))
  }
  fill($('workers'), [...workers.values()].map((w) => w.el))
  fill($('ready'), by('ready').map((j) => j.el))
  fill($('retry'), by('retry').sort((a, b) => a.due - b.due).map((j) => j.el))
  fill($('dead'), by('dead').reverse().map((j) => j.el))
  const done = by('done').reverse()
  fill($('done'), done.slice(0, SHOW_DONE).map((j) => j.el))
  for (const j of done.slice(SHOW_DONE)) jobs.delete(j.id)

  for (const j of all) j.replay.hidden = j.state !== 'dead'
  for (const s of ['ready', 'running', 'retry', 'dead']) $(`n-${s}`).textContent = by(s).length
  $('n-done').textContent = totals.done
  for (const k in totals) $(`t-${k}`).textContent = totals[k]

  const live = [...workers.values()].filter((w) => !w.crashed).length
  const full = all.length - done.length >= MAX_JOBS
  for (const b of document.querySelectorAll('[data-add]')) b.disabled = full
  $('add-worker').disabled = live >= MAX_WORKERS
  $('hint').textContent = full
    ? `The board is full at ${MAX_JOBS} jobs. Replay dead ones or let some finish.`
    : HINT

  tick()
  if (openJob) fillDetail()

  // Moving an element drops its focus, so give it back.
  if (focused !== document.activeElement && focused.isConnected) {
    const target = focused.hidden ? focused.parentElement.querySelector('.open, .btn:not([hidden])') : focused
    target?.focus({ preventScroll: true })
  }
  // A crashed worker's own button is gone; the next useful action is adding one.
  if (document.activeElement === document.body && focused.closest?.('.worker')) $('add-worker').focus({ preventScroll: true })

  if (calm.matches) return
  for (const [j, a] of before) {
    if (!j.el.isConnected) continue
    const b = j.el.getBoundingClientRect()
    const dx = a.left - b.left
    const dy = a.top - b.top
    if (dx || dy) j.el.animate([{ transform: `translate(${dx}px, ${dy}px)` }, { transform: 'none' }], { duration: 240, easing: 'steps(8)' })
  }
}

// Countdowns change between events.
function tick() {
  const now = Date.now()
  for (const j of jobs.values()) {
    let note = ''
    if (j.state === 'retry') note = j.due > now ? `retry in ${secs(j.due - now)}` : 'due, needs a worker'
    else if (j.state === 'running' && workers.get(j.worker)?.crashed)
      note = j.due > now ? `lease ends in ${secs(j.due - now)}` : 'waiting for a worker to claim it'
    else if (j.state === 'running') note = `attempt ${j.attempt + 1} of ${j.max}`
    else if (j.state === 'dead') note = `${j.attempt} attempts`
    if (j.note.textContent !== note) j.note.textContent = note
  }
}

function showDetail(job) {
  openJob = job
  fillDetail()
  $('detail').showModal()
}

function fillDetail() {
  const j = openJob
  $('d-title').textContent = `Job ${j.name}, ${j.type}`
  $('d-state').textContent = `${j.attempt} of ${j.max} attempts failed.${j.error ? ` Last error: ${j.error}.` : ''}`
  const list = $('d-history')
  while (list.children.length < j.history.length) list.append(make('li', '', j.history[list.children.length]))
}

$('detail').addEventListener('close', () => {
  const button = openJob.open
  openJob = null
  $('d-history').replaceChildren()
  if (button.isConnected) button.focus({ preventScroll: true })
})

async function start() {
  const go = new Go()
  const res = await fetch('demo.wasm')
  if (!res.ok) throw new Error(`demo.wasm: HTTP ${res.status}`)
  const { instance } = await WebAssembly.instantiate(await res.arrayBuffer(), go.importObject)
  go.run(instance).then(() => fail(new Error('the Go program exited')))

  for (const b of document.querySelectorAll('[data-add]')) b.onclick = () => queue.add(b.dataset.add)
  $('add-worker').onclick = () => queue.addWorker()
  setInterval(tick, 100)

  queue.addWorker()
  queue.addWorker()
  for (const type of ['good', 'flaky', 'good', 'failing', 'good']) queue.add(type)
}

function fail(err) {
  console.error(err)
  for (const b of document.querySelectorAll('.controls button')) b.disabled = true
  $('hint').textContent = "The queue couldn't run in this browser. Reload the page to try again."
}

start().catch(fail)
