export interface Window {
  platform: 'feishu';
  app: string;
  tenant: string;
  chat: string;
  kind: 'p2p' | 'group';
  topic: string | null;
}
export const windowKey = (w: Window): string => JSON.stringify([w.platform, w.app, w.tenant, w.kind, w.chat, w.topic]);
export const userKey = (w: Window, user: string): string => JSON.stringify([w.platform, w.app, w.tenant, user]);
export interface Inbound {
  window: Window;
  user: string;
  messageId: string;
  text: string;
  unsupported?: string;
}
export interface Model { provider: string; model: string; reasoningEffort?: string }
export interface ModelInfo extends Model { efforts: string[]; images: boolean }
export interface NativeSession { id: string; cwd: string }
export interface RunResult {
  errorCode?: string;
	textSource?: 'model' | 'system';
  state: 'completed' | 'cancelled' | 'failed' | 'paused' | 'unknown';
  text: string;
  usage?: { inputTokens: number; outputTokens: number };
  actualModel?: Model;
}
export interface HarnessPort {
  models(): Promise<ModelInfo[]>;
  validate(model: Model): Promise<void>;
  create(id: string, cwd: string, model: Model): Promise<void>;
  checkSession(id: string, cwd: string): Promise<void>;
  sessions(): Promise<NativeSession[]>;
  run(session: string, task: string, text: string, model: Model, onModel?: (model: Model) => void): Promise<RunResult>;
  cancel(session: string): void;
  steer(session: string, task: string, text: string): void;
  reconcile(session: string, task: string): Promise<RunResult | null>;
  close(): Promise<void>;
}
export type TaskState = 'queued' | 'running' | 'cancel_requested' | 'completed' | 'cancelled' | 'failed' | 'paused' | 'unknown';
export interface Task {
  id: string;
  session: string;
  window: Window;
  owner: string;
  messageId: string;
  text: string;
  state: TaskState;
  created: number;
  actualModel?: Model;
  result?: RunResult;
}
export interface Session {
  id: string;
  workspace: string;
  cwd: string;
  users: string[];
  model: Model;
}
export interface Binding { window: Window; workspace: string; session: string | null }
export interface Delivery {
  id: string;
  window: Window;
  replyTo: string;
  user: string;
  text: string;
  task?: string;
  state: 'pending' | 'sent';
  attempts: number;
  nextAttempt: number;
  group: string;
}
export interface Transport { send(delivery: Delivery): Promise<void> }
export class BridgeError extends Error {
  constructor(readonly code: string, readonly publicMessage: string) { super(code); }
}
