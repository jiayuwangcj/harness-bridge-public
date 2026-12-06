import { DatabaseSync } from 'node:sqlite';
import { randomUUID } from 'node:crypto';
import type { Binding, Delivery, Inbound, RunResult, Session, Task, Window } from './domain.js';
import { windowKey } from './domain.js';
import { splitText } from './text.js';

// One connection, synchronous transactions: no await can split a state transition and its outbox write.
export class Store {
  readonly db!: DatabaseSync;
  private writer?: DatabaseSync;
  constructor(path: string) {
    if (path !== ':memory:') {
      // SQLite's OS lock is released on process death; no stale PID files or lock stealing.
      this.writer = new DatabaseSync(`${path}.writer-lock`);
      try { this.writer.exec('PRAGMA busy_timeout=0; BEGIN EXCLUSIVE;'); }
      catch { this.writer.close(); throw new Error('STATE_WRITER_ALREADY_ACTIVE'); }
    }
    try {
      this.db = new DatabaseSync(path);
      this.db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
      CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
      INSERT OR IGNORE INTO meta VALUES ('schema', '1');
      CREATE TABLE IF NOT EXISTS bindings (id TEXT PRIMARY KEY, body TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS sessions (id TEXT PRIMARY KEY, body TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS tasks (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL, session TEXT NOT NULL, state TEXT NOT NULL, body TEXT NOT NULL);
      CREATE INDEX IF NOT EXISTS task_queue ON tasks(session,state,seq);
      CREATE TABLE IF NOT EXISTS receipts (id TEXT PRIMARY KEY, state TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS outbox (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL, state TEXT NOT NULL, body TEXT NOT NULL);`);
      if ((this.db.prepare("SELECT value FROM meta WHERE key='schema'").get() as { value: string }).value !== '1') throw new Error('STATE_SCHEMA_UNSUPPORTED');
    } catch (error) {
      this.db?.close();
      this.writer?.exec('ROLLBACK'); this.writer?.close();
      throw error;
    }
  }
  transaction<T>(f: () => T): T {
    this.db.exec('BEGIN IMMEDIATE');
    try { const result = f(); this.db.exec('COMMIT'); return result; }
    catch (e) { this.db.exec('ROLLBACK'); throw e; }
  }
  private get<T>(table: string, id: string): T | undefined {
    const row = this.db.prepare(`SELECT body FROM ${table} WHERE id=?`).get(id) as { body: string } | undefined;
    return row ? JSON.parse(row.body) as T : undefined;
  }
  private all<T>(table: string): T[] {
    return (this.db.prepare(`SELECT body FROM ${table} ORDER BY rowid`).all() as { body: string }[]).map(r => JSON.parse(r.body) as T);
  }
  binding(w: Window) { return this.get<Binding>('bindings', windowKey(w)); }
  bindings() { return this.all<Binding>('bindings'); }
  bind(b: Binding) { this.db.prepare('INSERT OR REPLACE INTO bindings VALUES (?,?)').run(windowKey(b.window), JSON.stringify(b)); }
  session(id: string) { return this.get<Session>('sessions', id); }
  sessions() { return this.all<Session>('sessions'); }
  saveSession(s: Session) { this.db.prepare('INSERT OR REPLACE INTO sessions VALUES (?,?)').run(s.id, JSON.stringify(s)); }
  task(id: string) { return this.get<Task>('tasks', id); }
  tasks() { return this.all<Task>('tasks'); }
  saveTask(t: Task) {
    this.db.prepare('INSERT INTO tasks(id,session,state,body) VALUES (?,?,?,?) ON CONFLICT(id) DO UPDATE SET state=excluded.state, body=excluded.body').run(t.id, t.session, t.state, JSON.stringify(t));
  }
  receiptKey(e: Inbound) { return JSON.stringify([windowKey(e.window), e.messageId]); }
  receive(e: Inbound): boolean {
    return this.db.prepare("INSERT OR IGNORE INTO receipts VALUES (?, 'received')").run(this.receiptKey(e)).changes === 1;
  }
  handled(e: Inbound) { this.db.prepare("UPDATE receipts SET state='handled' WHERE id=?").run(this.receiptKey(e)); }
  reply(e: Inbound, text: string, task?: string) {
    const group = randomUUID();
    for (const chunk of splitText(text)) this.delivery({ id: randomUUID(), group, window: e.window, replyTo: e.messageId, user: e.user, text: chunk, task, state: 'pending', attempts: 0, nextAttempt: 0 });
  }
  delivery(d: Delivery) {
    this.db.prepare('INSERT INTO outbox(id,state,body) VALUES (?,?,?) ON CONFLICT(id) DO UPDATE SET state=excluded.state,body=excluded.body').run(d.id, d.state, JSON.stringify(d));
  }
  deliveries() { return this.all<Delivery>('outbox'); }
  finish(task: Task, result: RunResult) {
    this.transaction(() => {
      this.saveTask({ ...task, state: result.state, result, actualModel: result.actualModel ?? task.actualModel });
      this.reply({ window: task.window, messageId: task.messageId, user: task.owner, text: '' }, `[${result.state}] ${task.id}\n${result.text}`, task.id);
    });
  }
  close() {
    if (this.db.isOpen) this.db.close();
    if (this.writer?.isOpen) { this.writer.exec('ROLLBACK'); this.writer.close(); }
  }
}
