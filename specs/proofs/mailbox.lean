import Quint

/-! `specs/mailbox.qnt` 的证明，对任意多的指令、会话、任务、名额、故障和步数都成立。分两部分。

**安全性**（坏事永远不发生，不需要任何前提）：三条 Quint 不变量。归纳不变量 `Inv` 分两半：账本、在途请求与回执
之间的规律（`Ledger`），和宿主机上每个任务自身的规律（`Engine`）。

**停止必定生效**（好事最终发生，必须有前提）：`every_command_settles` 与 `submitted_stop_takes_effect`。前提写在
`Calm` 里：从某个时刻起连接一直保持，发出的请求在放弃之前得到应答，时钟在走。证明先给出排队的规律（`Lined`、
`Front`），再说明每一步怎样改变信箱（`Moves`、`Hears`），最后对“前面还有几条没结清”做归纳。

没有证明的：引擎收到中断之后真的停下来（取决于引擎）。 -/

quint_module "../mailbox.qnt" (main := mailboxProtocol)
  (invariants := [startsAtMostOncePerAttempt, stopIsFinal, settledOutcomeIsTrue,
                  dispatchRespectsOrder, readyIsDispatched, conversationIsSerial])

#gen_steps

open Quint

abbrev rowOf (s : State_) (c : String) : Row := Map.get s.rows c
abbrev callOf (s : State_) (c : String) : Call := Map.get s.calls c
abbrev receiptOf (s : State_) (c : String) : String := Map.get s.receipts c
abbrev runOf (s : State_) (r : String) : Run := Map.get s.runs r

abbrev Unsettled (row : Row) : Prop :=
  row.status = "pending" ∨ row.status = "claimed" ∨ row.status = "unconfirmed"

/-- 审批之外的指令：网关受理之后留有记录，离线时也能提交。 -/
def Lasting (command : Command) : Prop :=
  command.kind = "create" ∨ command.kind = "submit" ∨ command.kind = "stop"

@[grind →] theorem Lasting.submit {command : Command} (h : command.kind = "submit") : Lasting command :=
  Or.inr (Or.inl h)

@[grind →] theorem Lasting.stop {command : Command} (h : command.kind = "stop") : Lasting command :=
  Or.inr (Or.inr h)

/-- 有一份请求可能到达宿主机：网关正等着它，或者早已不等了。 -/
abbrev Requested (s : State_) (c : String) : Prop :=
  (callOf s c).op ≠ "none" ∨ ∃ m ∈ s.late, m.cmd = c

/-- `c` 是否为任务 `r` 的提交。 -/
abbrev Submits (s : State_) (c r : String) : Prop :=
  c ∈ s.rows ∧ (commandOf s c).kind = "submit" ∧ (commandOf s c).task = r

/-- 排在停止 `c` 之前、提交同一任务的指令都已结清。 -/
abbrev Cleared (s : State_) (c : String) : Prop :=
  ∀ p ∈ s.rows, (commandOf s p).kind = "submit" → (commandOf s p).conv = (commandOf s c).conv →
    (commandOf s p).task = (commandOf s c).task → isBefore s p c = true → ¬ Unsettled (rowOf s p)

/-- 账本、在途请求与回执之间的规律。 -/
structure Ledger (s : State_) : Prop where
  calls : ∀ c, c ∈ s.calls ↔ c ∈ s.rows
  receipts : ∀ c, c ∈ s.receipts ↔ c ∈ s.rows
  listed : ∀ c ∈ s.mailbox, c ∈ s.rows ∧ (rowOf s c).status ≠ "absent"
  late : ∀ m ∈ s.late, m.cmd ∈ s.rows
  known : ∀ c ∈ s.rows, (rowOf s c).status = "absent" ∨ Unsettled (rowOf s c) ∨ (rowOf s c).status = "committed" ∨
    (rowOf s c).status = "expired" ∨ (rowOf s c).status = "rejected" ∨ (rowOf s c).status = "cancelled"
  receipt : ∀ c ∈ s.rows, receiptOf s c = "none" ∨ receiptOf s c = "committed" ∨ receiptOf s c = "closed"
  calling : ∀ c ∈ s.rows, (callOf s c).op ≠ "none" → (rowOf s c).status = "claimed"
  silent : ∀ c ∈ s.rows, (callOf s c).op = "none" → (callOf s c).reply = ""
  reply : ∀ c ∈ s.rows,
    (callOf s c).reply = "" ∨
    (callOf s c).reply = "committed" ∧ receiptOf s c = "committed" ∨
    ((callOf s c).reply = "expired" ∨ (callOf s c).reply = "orphan" ∨ (callOf s c).reply = "closed") ∧
      receiptOf s c = "closed" ∨
    (callOf s c).reply = "refused" ∧ ¬ Lasting (commandOf s c)
  untouched : ∀ c ∈ s.rows, (rowOf s c).status = "pending" ∨ (rowOf s c).status = "cancelled" ∨
    (rowOf s c).status = "absent" ∧ Lasting (commandOf s c) →
    receiptOf s c = "none" ∧ ¬ Requested s c
  committed : ∀ c ∈ s.rows, (rowOf s c).status = "committed" → receiptOf s c = "committed"
  closed : ∀ c ∈ s.rows, (rowOf s c).status = "expired" ∨ (rowOf s c).status = "rejected" →
    receiptOf s c = "closed"
  cleared : ∀ c ∈ s.rows, (commandOf s c).kind = "stop" → Requested s c → Cleared s c

/-- 任务编号只用于一次提交。 -/
abbrev Single (s : State_) (r : String) : Prop :=
  ∀ p q, Submits s p r → Submits s q r → p = q

/-- 宿主机上一个任务自身的规律。 -/
structure Steady (effects : List Effect) (r : String) (run : Run) : Prop where
  starts : 0 ≤ run.starts ∧ run.starts ≤ run.attempt
  toStart : run.status = "pending" → run.starts < run.attempt
  attempted : run.status = "pending" ∨ isActive run = true ∨ run.status = "unknown" → 1 ≤ run.attempt
  start : { kind := "start", task := r } ∈ effects → run.status = "pending"
  respond : { kind := "respond", task := r } ∈ effects → run.card = "accepted"
  card : run.card = "open" ∨ run.card = "accepted" → run.status = "waiting" ∧ run.attempt = 1

/-- 这个任务已经提交到宿主机；状态为空表示没有这个编号。 -/
abbrev Exists (run : Run) : Prop := run.status ≠ "none" ∧ run.status ≠ ""

/-- 停止生效之后任务 `r` 的样子：首次执行不会再启动，也没有待批准的卡片。 -/
structure Halted (s : State_) (r : String) : Prop where
  idle : (runOf s r).status = "queued" ∨ (runOf s r).status = "pending" ∨ (runOf s r).status = "starting" ∨
    (runOf s r).status = "running" ∨ (runOf s r).status = "waiting" → 1 < (runOf s r).attempt
  never : (runOf s r).status = "none" →
    ∀ p, Submits s p r → ¬ Unsettled (rowOf s p) ∧ (rowOf s p).status ≠ "absent" ∧ receiptOf s p ≠ "committed"

structure Engine (s : State_) : Prop where
  steady : ∀ r, Steady s.effects r (runOf s r)
  ran : ∀ p r, Submits s p r → receiptOf s p = "committed" → (runOf s r).status ≠ "none"
  born : ∀ r, Exists (runOf s r) →
    ∃ p, Submits s p r ∧ receiptOf s p = "committed" ∧ (commandOf s p).conv = (runOf s r).conv
  halted : ∀ r ∈ s.stopped, Single s r → Halted s r
  acted : ∀ r ∈ s.actedAfterStop, ¬ Single s r

structure Inv (s : State_) : Prop where
  ledger : Ledger s
  engine : Engine s

@[grind =] theorem isUnsettled_iff (row : Row) : isUnsettled row = true ↔ Unsettled row := by
  simp [isUnsettled]

@[grind =] theorem offlineAllowed_iff (command : Command) : offlineAllowed command = true ↔ Lasting command := by
  simp [offlineAllowed, Lasting]

@[grind =] theorem isActive_iff (run : Run) : isActive run = true ↔ run.status = "pending" ∨
    run.status = "starting" ∨ run.status = "running" ∨ run.status = "waiting" ∨ run.status = "cancelling" := by
  simp [isActive]

theorem foldl_keeps {α σ} {P : σ → Prop} {l : List α} {f : σ → α → σ} {init : σ}
    (h : ∀ acc, ∀ x ∈ l, P acc → P (f acc x)) (h0 : P init) : P (Quint.List.foldl l init f) := by
  induction l generalizing init with
  | nil => exact h0
  | cons x l ih => exact ih (fun acc y hy => h acc y (by simp [hy])) (h _ x (by simp) h0)

/-! ### 先后 -/

theorem isBefore_iff (s : State_) (p c : String) :
    isBefore s p c = true ↔ ∃ a b, s.mailbox = a ++ b ∧ p ∈ a ∧ c ∈ b := by
  simp only [isBefore, Set.exists_eq_true, Bool.and_eq_true, decide_eq_true_eq, List.mem_indices]
  have len : ∀ l : _root_.List String, Quint.List.length l = (l.length : Int) := fun _ => rfl
  simp only [List.nth_eq, len]
  constructor
  · rintro ⟨i, ⟨hi0, hi⟩, hp, j, ⟨hj0, hj⟩, hij, hc⟩
    have hi' : i.toNat < s.mailbox.length := by omega
    have hj' : j.toNat < s.mailbox.length := by omega
    simp only [show ¬ i < 0 by omega, show ¬ j < 0 by omega, ite_false, _root_.List.getElem?_eq_getElem hi',
      _root_.List.getElem?_eq_getElem hj', Option.getD_some] at hp hc
    refine ⟨s.mailbox.take j.toNat, s.mailbox.drop j.toNat, by simp, ?_, ?_⟩
    · rw [_root_.List.mem_take_iff_getElem]
      exact ⟨i.toNat, by omega, hp⟩
    · rw [_root_.List.mem_drop_iff_getElem]
      exact ⟨0, by omega, by simpa using hc⟩
  · rintro ⟨a, b, h, hp, hc⟩
    obtain ⟨i, hi, rfl⟩ := _root_.List.mem_iff_getElem.mp hp
    obtain ⟨j, hj, rfl⟩ := _root_.List.mem_iff_getElem.mp hc
    have size : s.mailbox.length = a.length + b.length := by simp [h]
    refine ⟨i, by omega, ?_, (a.length + j : Nat), by omega, by omega, ?_⟩
    · simp [h, show ¬ (i : Int) < 0 by omega, _root_.List.getElem?_append_left hi, _root_.List.getElem?_eq_getElem hi]
    · rw [h]
      simp only [show ¬ ((a.length + j : Nat) : Int) < 0 by omega, ite_false, Int.toNat_natCast]
      simp [hj]

/-- 先后只取决于信箱的次序；登记只会排到最后，删去一条不影响其余的次序。 -/
theorem before_append {s t : State_} {x p c : String} (h : t.mailbox = s.mailbox ++ [x])
    (hb : isBefore t p c = true) : isBefore s p c = true ∨ c = x ∧ p ∈ s.mailbox := by
  simp only [isBefore_iff, h] at *
  obtain ⟨a, b, hab, hp, hc⟩ := hb
  rcases _root_.List.eq_nil_or_concat b with rfl | ⟨b', y, rfl⟩
  · simp at hc
  · rw [_root_.List.concat_eq_append, ← _root_.List.append_assoc] at hab
    have := _root_.List.append_inj' hab rfl
    grind

theorem before_select {s t : State_} {q : String → Bool} {p c : String}
    (h : t.mailbox = List.select s.mailbox q) (hb : isBefore t p c = true) : isBefore s p c = true := by
  simp only [isBefore_iff, h, List.select] at *
  obtain ⟨a, b, hab, hp, hc⟩ := hb
  obtain ⟨a', b', h', rfl, rfl⟩ := _root_.List.filter_eq_append_iff.mp hab
  exact ⟨a', b', h', (_root_.List.mem_filter.mp hp).1, (_root_.List.mem_filter.mp hc).1⟩

theorem before_same {s t : State_} (h : t.mailbox = s.mailbox) : isBefore t = isBefore s := by
  funext p c; simp [isBefore, h]

theorem before_mem {s : State_} {p c : String} (h : isBefore s p c = true) : p ∈ s.mailbox ∧ c ∈ s.mailbox := by
  rw [isBefore_iff] at h; grind

theorem commandOf_same {s t : State_} (h : t.scenario = s.scenario) : commandOf t = commandOf s := by
  funext c; simp [commandOf, h]

theorem cleared_of_ready {s : State_} {c : String} (hk : (commandOf s c).kind = "stop")
    (h : isReady s c = true) : Cleared s c := by
  intro p hp kp cp tp hb hu
  simp only [isReady, Bool.not_eq_true', Set.exists, ] at h
  have h := Bool.eq_false_iff.mp h
  apply h
  simp only [_root_.List.any_eq_true, Set.mem_toList, Map.mem_keys, Bool.and_eq_true, decide_eq_true_eq,
    isUnsettled_iff]
  exact ⟨p, hp, ⟨⟨hu, cp⟩, by simp [mustWaitFor, hk, kp, tp]⟩, hb⟩

/-! ### 网关的步骤 -/

/-- 网关不碰宿主机的任何东西，结清了的指令也一直是结清的。 -/
structure Relays (s t : State_) : Prop where
  scenario : t.scenario = s.scenario
  receipts : t.receipts = s.receipts
  runs : t.runs = s.runs
  effects : t.effects = s.effects
  stopped : t.stopped = s.stopped
  acted : t.actedAfterStop = s.actedAfterStop
  rows : ∀ c, c ∈ t.rows ↔ c ∈ s.rows
  settled : ∀ c ∈ s.rows, (commandOf s c).kind = "submit" →
    ¬ Unsettled (rowOf s c) → (rowOf s c).status ≠ "absent" →
    ¬ Unsettled (rowOf t c) ∧ (rowOf t c).status ≠ "absent"

theorem Engine.relay {s t : State_} (inv : Engine s) (h : Relays s t) : Engine t := by
  obtain ⟨hsc, hrc, hr, he, hst, ha, hrows, hset⟩ := h
  obtain ⟨steady, ran, born, halted, acted⟩ := inv
  have hcmd := commandOf_same hsc
  have single : ∀ r, Single t r ↔ Single s r := by simp only [Single, Submits, hcmd, hrows, implies_true]
  refine ⟨?_, ?_, ?_, fun r h1 h2 => ?_, ?_⟩
  · simpa only [runOf, hr, he] using steady
  · simpa only [Submits, runOf, receiptOf, hr, hrc, hcmd, hrows] using ran
  · simpa only [Submits, runOf, receiptOf, hr, hrc, hcmd, hrows] using born
  · obtain ⟨idle, never⟩ := halted r (hst ▸ h1) ((single r).mp h2)
    refine ⟨by simpa only [runOf, hr] using idle, fun h p ⟨hp, kp, tp⟩ => ?_⟩
    have := never (by simpa only [runOf, hr] using h) p ⟨(hrows p).mp hp, hcmd ▸ kp, hcmd ▸ tp⟩
    have := hset p ((hrows p).mp hp) (hcmd ▸ kp) this.1 this.2.1
    grind
  · simpa only [ha, single] using acted

theorem put_put {ν} [Inhabited ν] (m : Map String ν) (k : String) (a b : ν) :
    Map.put (Map.put m k a) k b = Map.put m k b := by
  apply Std.ExtTreeMap.ext_getElem?
  intro j
  simp only [Map.put, Std.ExtTreeMap.getElem?_insert]
  split <;> rfl

set_option hygiene false in
/-- 拆开 `Inv`，再把新状态 `t` 写开：宿主机一侧用 `Engine.relay`，账本一侧逐条证。 -/
macro "relay " inv:term:max "[" fs:Lean.Parser.Tactic.grindParam,* "]" : tactic => `(tactic| (
  have hcmd : ∀ c, commandOf t c = commandOf s c := congrFun (commandOf_same (s := s) (t := t) (by subst ht; rfl))
  refine ⟨?_, ($inv).engine.relay ?_⟩
  · obtain ⟨⟨_, _, _, _, hknown, _, _, _, _, _, _, _, _⟩, _⟩ := $inv
    subst ht
    constructor
    case known => grind (splits := 16) [$fs,*]
    all_goals clear hknown
    all_goals (try simp only [hcmd]) <;> grind (splits := 16) [$fs,*]
  · obtain ⟨⟨_, _, _, _, hknown, _, _, _, _, _, _, _, _⟩, _⟩ := $inv
    subst ht
    clear hknown
    constructor <;> (try simp only [hcmd]) <;> grind (splits := 16) [$fs,*]))

/-- 只动租约、逾期标记和在线与否。 -/
theorem Inv.relabel {s t : State_} (inv : Inv s) {online : Bool} {rows : Map String Row}
    (hrows : ∀ c, c ∈ rows ↔ c ∈ s.rows) (hsame : ∀ c ∈ s.rows, (Map.get rows c).status = (rowOf s c).status)
    (ht : t = { s with online := online, rows := rows }) : Inv t := by
  have hb : ∀ p c, isBefore t p c = isBefore s p c := fun p => congrFun (congrFun (before_same (s := s) (t := t) (by subst ht; rfl)) p)
  relay inv []

theorem Inv.abandon {s t : State_} (inv : Inv s) {c : String} (hc : c ∈ s.rows)
    (ht : t = mailboxProtocol.abandon s c) : Inv t := by
  -- 放弃等待只会把网关正等着的那一份请求变成迟到的请求。
  obtain ⟨late, hlate, ht⟩ : ∃ late, (∀ m ∈ late, m ∈ s.late ∨ m.cmd = c ∧ (callOf s c).op ≠ "none") ∧
      t = { s with calls := Map.put s.calls c NO_CALL, late := late } :=
    ⟨(mailboxProtocol.abandon s c).late, by grind [mailboxProtocol.abandon], ht⟩
  have hb : ∀ p c, isBefore t p c = isBefore s p c := fun p => congrFun (congrFun (before_same (s := s) (t := t) (by subst ht; rfl)) p)
  relay inv [NO_CALL]

theorem Inv.unconfirm {s t : State_} (inv : Inv s) {c : String} (hc : c ∈ s.rows)
    (hop : (callOf s c).op = "none") (hu : (rowOf s c).status = "claimed" ∨ (rowOf s c).status = "unconfirmed")
    (ht : t = markUnconfirmed s c) : Inv t := by
  have hb : ∀ p c, isBefore t p c = isBefore s p c := fun p => congrFun (congrFun (before_same (s := s) (t := t) (by subst ht; rfl)) p)
  relay inv [markUnconfirmed]

theorem Inv.call {s t : State_} (inv : Inv s) {c op : String} {waiting : Bool} (hc : c ∈ s.rows)
    (hop : op ≠ "none") (hu : Unsettled (rowOf s c)) (hcl : (commandOf s c).kind = "stop" → Cleared s c)
    (ht : t = mailboxProtocol.call s c op waiting) : Inv t := by
  have hb : ∀ p c, isBefore t p c = isBefore s p c := fun p => congrFun (congrFun (before_same (s := s) (t := t) (by subst ht; rfl)) p)
  relay inv [mailboxProtocol.call]

/-- 结清一条指令，说法须与回执相符。 -/
theorem Inv.conclude {s t : State_} (inv : Inv s) {c status : String} (hc : c ∈ s.rows)
    (h : status = "committed" ∧ receiptOf s c = "committed" ∨
      (status = "expired" ∨ status = "rejected") ∧ receiptOf s c = "closed" ∨
      status = "cancelled" ∧ receiptOf s c = "none" ∧ ¬ Requested s c)
    (ht : t = { s with rows := Map.put s.rows c { NO_ROW with status := status }, calls := Map.put s.calls c NO_CALL }) :
    Inv t := by
  have hb : ∀ p c, isBefore t p c = isBefore s p c := fun p => congrFun (congrFun (before_same (s := s) (t := t) (by subst ht; rfl)) p)
  relay inv [NO_ROW, NO_CALL]

theorem Inv.drop {s t : State_} (inv : Inv s) {c : String} (hc : c ∈ s.rows) (hk : ¬ Lasting (commandOf s c))
    (ht : t = { s with
      mailbox := Quint.List.select s.mailbox fun x => decide (x ≠ c)
      rows := Map.put s.rows c NO_ROW, calls := Map.put s.calls c NO_CALL }) : Inv t := by
  have hb := fun p c => before_select (s := s) (t := t) (p := p) (c := c) (by subst ht; rfl)
  relay inv [NO_ROW, NO_CALL]

/-- 登记一条新的指令。 -/
theorem Inv.register {s t : State_} (inv : Inv s) {c : String} {row : Row} (hc : c ∈ s.rows)
    (ha : (rowOf s c).status = "absent")
    (hr : row.status = "claimed" ∨ row.status = "pending" ∧ Lasting (commandOf s c))
    (ht : t = { s with mailbox := s.mailbox ++ [c], rows := Map.put s.rows c row }) : Inv t := by
  have hb := fun p c => before_append (s := s) (t := t) (p := p) (c := c) (by subst ht; rfl)
  have hm := fun p c => before_mem (s := s) (p := p) (c := c)
  relay inv []

/-- 认领并派发就绪的指令。认领只会让本来就没结清的指令换一种没结清的样子。 -/
theorem Inv.dispatch {s : State_} (inv : Inv s) : Inv (dispatchReady s) := by
  unfold dispatchReady
  split
  · exact inv
  refine (foldl_keeps (P := fun acc => Inv acc ∧ acc.scenario = s.scenario ∧ acc.mailbox = s.mailbox ∧
    (∀ c, c ∈ acc.rows ↔ c ∈ s.rows) ∧
    ∀ c, Unsettled (rowOf acc c) ↔ Unsettled (rowOf s c)) ?_ ⟨inv, rfl, rfl, by simp, by simp⟩).1
  rintro acc c hc ⟨ih, hsc, hm, hrows, hu⟩
  have hcs := (inv.ledger.listed c hc).1
  dsimp only
  split
  case isFalse => exact ⟨ih, hsc, hm, hrows, hu⟩
  case isTrue h =>
    simp only [Bool.and_eq_true, isUnsettled_iff] at h
    have hcmd := commandOf_same hsc
    have hb := before_same hm
    refine ⟨ih.call ((hrows c).mpr hcs) (by split <;> decide) ((hu c).mpr h.1.1.1) (fun hk => ?_) rfl, hsc, hm, ?_, ?_⟩
    · have := cleared_of_ready (hcmd ▸ hk) h.1.2
      intro p hp kp cp tp hbp
      rw [hcmd] at kp cp tp
      rw [hb] at hbp
      exact fun hup => this p ((hrows p).mp hp) kp cp tp hbp ((hu p).mp hup)
    · intro d; simp only [mailboxProtocol.call]; grind
    · intro d; simp only [mailboxProtocol.call]; grind

theorem Inv.offline {s : State_} (inv : Inv s) : Inv (goOffline s) :=
  inv.relabel (online := false) (rows := (goOffline s).rows) (by simp [goOffline]) (by grind [goOffline]) rfl

theorem mem_callsInOrder (s : State_) (c : String) :
    c ∈ callsInOrder s ↔ c ∈ s.mailbox ∧ (callOf s c).op ≠ "none" := by
  simp [callsInOrder]

/-- 放弃名单 `l` 上的一条。名单里的都被认领过，而且尚未结清。 -/
abbrev Waiting (l : _root_.List String) (s : State_) : Prop :=
  ∀ c ∈ l, c ∈ s.rows ∧ ((rowOf s c).status = "claimed" ∨ (rowOf s c).status = "unconfirmed")

theorem waiting_calls {s : State_} (inv : Inv s) : Waiting (callsInOrder s) s := by
  obtain ⟨⟨_, _, _, _, _, _, _, _, _, _, _, _, _⟩, _⟩ := inv
  grind [mem_callsInOrder]

theorem Inv.lose {s : State_} (inv : Inv s) : Inv (loseConnection s) := by
  apply Inv.offline
  refine (foldl_keeps (P := fun acc => Inv acc ∧ Waiting (callsInOrder s) acc) ?_ ⟨inv, waiting_calls inv⟩).1
  rintro acc c hc ⟨ih, hw⟩
  have left := ih.abandon (hw c hc).1 rfl
  refine ⟨left.unconfirm (c := c) (hw c hc).1 ?_ (hw c hc).2 rfl, ?_⟩
  · simp [callOf, mailboxProtocol.abandon, NO_CALL]
  · intro d hd
    have := hw d hd
    simp only [markUnconfirmed, mailboxProtocol.abandon]
    grind

theorem Inv.crash {s : State_} (inv : Inv s) :
    Inv (goOffline (Quint.List.foldl (callsInOrder s) s fun acc c => mailboxProtocol.abandon acc c)) := by
  apply Inv.offline
  refine (foldl_keeps (P := fun acc => Inv acc ∧ Waiting (callsInOrder s) acc) ?_ ⟨inv, waiting_calls inv⟩).1
  rintro acc c hc ⟨ih, hw⟩
  exact ⟨ih.abandon (hw c hc).1 rfl, hw⟩

theorem Inv.connect {s : State_} (inv : Inv s) : Inv (connect s) :=
  (inv.lose.relabel (online := true) (rows := (loseConnection s).rows) (by simp) (by simp) rfl).dispatch

theorem Inv.tick {s : State_} (inv : Inv s) : Inv (tick s) := by
  unfold mailboxProtocol.tick
  apply Inv.dispatch
  generalize hag : ({ s with rows := _ } : State_) = aged
  have iag : Inv aged :=
    inv.relabel (online := s.online) (rows := aged.rows) (by subst hag; simp) (by subst hag; grind) (by subst hag; rfl)
  refine (foldl_keeps (P := fun acc => Inv acc ∧ Waiting (callsInOrder aged) acc ∧
    acc.scenario = aged.scenario ∧ acc.mailbox = aged.mailbox ∧ (∀ c, c ∈ acc.rows ↔ c ∈ aged.rows) ∧
    ∀ c, Unsettled (rowOf acc c) ↔ Unsettled (rowOf aged c)) ?_ ⟨iag, waiting_calls iag, rfl, rfl, by simp, by simp⟩).1
  rintro acc c hc ⟨ih, hw, hsc, hm, hrows, hu⟩
  have hc := (List.mem_select _ _ _).mp hc |>.1
  have left := ih.abandon (hw c hc).1 rfl
  have hcmd := commandOf_same hsc
  have hb := before_same hm
  dsimp only
  split
  · refine ⟨left.call (hw c hc).1 (by decide) (Or.inr (hw c hc).2) (fun hk => ?_) rfl, ?_, hsc, hm, ?_, ?_⟩
    · have hk : (commandOf aged c).kind = "stop" := hcmd ▸ hk
      have hr := (mem_callsInOrder aged c).mp hc
      have := iag.ledger.cleared c (iag.ledger.listed c hr.1).1 hk (Or.inl hr.2)
      intro p hp kp cp tp hbp hup
      exact this p ((hrows p).mp hp) (hcmd ▸ kp) (hcmd ▸ cp) (hcmd ▸ tp) (hb ▸ hbp) ((hu p).mp hup)
    all_goals intro d; simp only [mailboxProtocol.call, mailboxProtocol.abandon]; grind
  · refine ⟨left.unconfirm (c := c) (hw c hc).1 (by simp [callOf, mailboxProtocol.abandon, NO_CALL]) (hw c hc).2 rfl,
      ?_, hsc, hm, ?_, ?_⟩
    all_goals intro d; simp only [markUnconfirmed, mailboxProtocol.abandon]; grind

theorem Inv.submit {s : State_} (inv : Inv s) {c : String} (hc : c ∈ s.rows) (ha : (rowOf s c).status = "absent") :
    Inv (submit s c) := by
  unfold mailboxProtocol.submit
  dsimp only
  split
  case isTrue h =>
    simp only [Bool.and_eq_true] at h
    have reg := inv.register (row := { rowOf s c with status := "claimed" }) hc ha (Or.inl rfl) rfl
    refine reg.call (c := c) (op := "consume") (waiting := true) (by simp) (by decide) (by simp only [rowOf, Map.get_put_self]; exact Or.inr (Or.inl rfl)) (fun hk => ?_)
      (by simp only [mailboxProtocol.call, put_put, Map.get_put_self])
    have := cleared_of_ready (s := { s with mailbox := s.mailbox ++ [c] }) hk h.1.2
    intro p hp kp cp tp hbp hup
    by_cases hpc : p = c
    · subst hpc; simp [commandOf] at hk kp; simp [hk] at kp
    · exact this p (by grind) kp cp tp hbp (by grind)
  case isFalse =>
    split
    case isTrue h => exact inv.register hc ha (Or.inr ⟨rfl, (offlineAllowed_iff _).mp h⟩) rfl
    case isFalse => exact inv

theorem Inv.receive {s : State_} (inv : Inv s) {c : String} (hc : c ∈ s.rows) (hr : (callOf s c).reply ≠ "") :
    Inv (receiveReply s c) := by
  have hl := inv.ledger
  have reply := hl.reply c hc
  have calling := hl.calling c hc fun h => hr (hl.silent c hc h)
  unfold receiveReply
  dsimp only
  split
  · exact (inv.conclude (status := "committed") hc (by grind) rfl).dispatch
  split
  · exact (inv.conclude (status := "expired") hc (by grind) rfl).dispatch
  split
  · split
    · exact (inv.conclude (status := "rejected") hc (by grind) rfl).dispatch
    · exact (inv.drop hc (by grind) rfl).dispatch
  split
  · exact inv.call hc (by decide) (by grind) (fun hk => hl.cleared c hc hk (Or.inl fun h => hr (hl.silent c hc h))) rfl
  · exact (inv.drop hc (by grind) rfl).dispatch

/-! ### 宿主机的步骤 -/

/-- 账本的规律与宿主机的任务无关。 -/
theorem Ledger.frame {s t : State_} (inv : Ledger s) (hsc : t.scenario = s.scenario) (hr : t.rows = s.rows)
    (hc : t.calls = s.calls) (hm : t.mailbox = s.mailbox) (hrc : t.receipts = s.receipts)
    (hl : ∀ m ∈ t.late, m ∈ s.late) : Ledger t := by
  have hcmd := congrFun (commandOf_same hsc)
  have hb := fun p => congrFun (congrFun (before_same hm) p)
  obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
  constructor <;> grind

/-- 旧的请求不再到达。 -/
theorem Inv.lessLate {s t : State_} (inv : Inv s) {late : Set LateRequest} (hl : ∀ m ∈ late, m ∈ s.late)
    (ht : t = { s with late := late }) : Inv t := by
  subst ht
  exact ⟨inv.ledger.frame rfl rfl rfl rfl rfl hl, inv.engine.relay ⟨rfl, rfl, rfl, rfl, rfl, rfl, by simp, by grind⟩⟩

/-- 只动一个已经提交到宿主机的任务，连同它自己的副作用。 -/
theorem Inv.change {s t : State_} (inv : Inv s) {r : String} {run : Run} {effects : List Effect} {acted : Set String}
    (was : Exists (runOf s r)) (now : Exists run) (hconv : run.conv = (runOf s r).conv) (steady : Steady effects r run)
    (halt : r ∈ s.stopped → Single s r → run.status = "queued" ∨ run.status = "pending" ∨ run.status = "starting" ∨
      run.status = "running" ∨ run.status = "waiting" → 1 < run.attempt)
    (others : ∀ e ∈ effects, e ∈ s.effects ∨ e.task = r)
    (hacted : ∀ x ∈ acted, x ∈ s.actedAfterStop ∨ ¬ Single s x)
    (ht : t = { s with runs := Map.put s.runs r run, effects := effects, actedAfterStop := acted }) : Inv t := by
  have hcmd : ∀ c, commandOf t c = commandOf s c := congrFun (commandOf_same (s := s) (t := t) (by subst ht; rfl))
  refine ⟨inv.ledger.frame (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl)
    (by subst ht; rfl) (by subst ht; simp), ?_⟩
  obtain ⟨hsteady, ran, born, halted, hact⟩ := inv.engine
  have single : ∀ r, Single t r ↔ Single s r := by
    intro r; simp only [Single, Submits, hcmd]; subst ht; rfl
  have hrun : ∀ x, runOf t x = if r = x then run else runOf s x := by subst ht; grind
  have hrc : ∀ x, receiptOf t x = receiptOf s x := by subst ht; simp
  have hsub : ∀ p x, Submits t p x ↔ Submits s p x := by
    intro p x; simp only [Submits, hcmd]; subst ht; rfl
  have heff : t.effects = effects := by subst ht; rfl
  have hrow : ∀ x, rowOf t x = rowOf s x := by subst ht; simp
  have hst : t.stopped = s.stopped := by subst ht; rfl
  have hac : t.actedAfterStop = acted := by subst ht; rfl
  clear ht
  refine ⟨fun x => ?_, fun p x => ?_, fun x => ?_, fun x h1 h2 => ?_, fun x => ?_⟩
  · rw [hrun, heff]
    split
    case isTrue h => exact h ▸ steady
    case isFalse h =>
      obtain ⟨_, _, _, h1, h2, _⟩ := hsteady x
      constructor <;> grind
  · rw [hrun, hsub, hrc]; have := ran p x; grind
  · rw [hrun]
    simp only [hsub, hrc, hcmd]
    have := born x
    split
    case isTrue h => subst h; intro _; rw [hconv]; exact this was
    case isFalse h => exact this
  · rw [single] at h2
    rw [hst] at h1
    obtain ⟨idle, never⟩ := halted x h1 h2
    constructor
    · rw [hrun]; grind
    · simp only [hrun, hsub, hrow, hrc]; grind
  · rw [hac, single]; have := hact x; have := hacted x; grind

theorem Inv.lessEffects {s t : State_} (inv : Inv s) {effects : List Effect} (he : ∀ e ∈ effects, e ∈ s.effects)
    (ht : t = { s with effects := effects }) : Inv t := by
  subst ht
  refine ⟨inv.ledger.frame rfl rfl rfl rfl rfl (by simp), ?_⟩
  obtain ⟨steady, ran, born, halted, acted⟩ := inv.engine
  refine ⟨fun x => ?_, ran, born, fun r h1 h2 => ⟨(halted r h1 h2).idle, (halted r h1 h2).never⟩, acted⟩
  obtain ⟨_, _, _, _, _, _⟩ := steady x
  constructor <;> grind

theorem Inv.spawn {s : State_} (inv : Inv s) {r : String}
    (h : (runOf s r).status = "queued" ∨ (runOf s r).status = "unknown") : Inv (spawn s r) := by
  have steady := inv.engine.steady r
  have halted := inv.engine.halted r
  have := steady.attempted; have := steady.starts; have := steady.start; have := steady.respond; have := steady.card
  refine inv.change (r := r) (run := runOf (mailboxProtocol.spawn s r) r) (effects := s.effects ++ [⟨"start", r⟩])
    (acted := s.actedAfterStop) ?_ ?_ ?_ ?_ ?_ (by grind) (by grind) ?_
  any_goals simp only [runOf, mailboxProtocol.spawn, Map.get_setBy_self]
  · grind
  · grind
  · constructor <;> grind
  · intro h1 h2; have := (halted h1 h2).idle; grind
  · simp [Map.setBy, Map.get_put_self]

theorem promote_cases (s : State_) (conv : String) : promote s conv = s ∨
    ∃ r, (runOf s r).status = "queued" ∧ promote s conv = spawn s r := by
  unfold promote
  dsimp only
  split
  · exact Or.inl rfl
  case isFalse h =>
    refine Or.inr ⟨_, ?_, rfl⟩
    generalize hq : Quint.List.select (runsIn s conv) _ = queued at h
    cases queued with
    | nil => simp at h
    | cons x l =>
      have : x ∈ x :: l := by simp
      rw [← hq] at this
      simp only [List.mem_select, decide_eq_true_eq] at this
      exact this.2

theorem Inv.promote {s : State_} (inv : Inv s) (conv : String) : Inv (promote s conv) := by
  rcases promote_cases s conv with h | ⟨r, hr, h⟩ <;> rw [h]
  · exact inv
  · exact inv.spawn (Or.inl hr)

theorem Inv.finish {s : State_} (inv : Inv s) {r status : String} (was : Exists (runOf s r))
    (hs : status = "completed" ∨ status = "interrupted" ∨ status = "unknown" ∧ 1 ≤ (runOf s r).attempt) :
    Inv (finish s r status) := by
  have steady := inv.engine.steady r
  have := steady.starts
  apply Inv.promote
  refine inv.change (r := r) was ?_ ?_ ?_ ?_ ?_ ?_ rfl
  · grind
  · rfl
  · constructor <;> grind
  · grind
  · grind
  · grind

/-- 结束一个任务不影响别的任务，除非它正在排队。 -/
theorem finish_run (s : State_) (r status x : String) (hx : x = r ∨ (runOf s x).status ≠ "queued")
    (hs : status ≠ "queued") :
    (x ≠ r → runOf (finish s r status) x = runOf s x) ∧
    (x = r → (runOf (finish s r status) x).status = status ∧
      (runOf (finish s r status) x).attempt = (runOf s x).attempt) := by
  unfold mailboxProtocol.finish
  dsimp only
  generalize hu : ({ s with runs := _, effects := _ } : State_) = u
  have hrun : ∀ y, runOf u y = if r = y then runOf u r else runOf s y := by subst hu; grind
  have hr : (runOf u r).status = status ∧ (runOf u r).attempt = (runOf s r).attempt := by subst hu; simp [runOf]
  clear hu
  rcases promote_cases u (convOf s r) with h | ⟨q, hq, h⟩ <;> rw [h]
  · grind
  · have : ∀ y, y ≠ q → runOf (mailboxProtocol.spawn u q) y = runOf u y := by
      intro y hy; simp only [runOf, mailboxProtocol.spawn]; grind
    grind

/-- 逐个结束一批早已启动的任务。 -/
theorem Inv.finishAll {s : State_} (inv : Inv s) {l : _root_.List String} {status : String}
    (hl : ∀ r ∈ l, (runOf s r).status ≠ "queued" ∧ Exists (runOf s r) ∧ 1 ≤ (runOf s r).attempt)
    (hs : status = "interrupted" ∨ status = "unknown") :
    Inv (Quint.List.foldl l s fun acc r => mailboxProtocol.finish acc r status) := by
  refine (foldl_keeps (P := fun acc => Inv acc ∧
    ∀ r ∈ l, (runOf acc r).status ≠ "queued" ∧ Exists (runOf acc r) ∧ 1 ≤ (runOf acc r).attempt) ?_ ⟨inv, hl⟩).1
  rintro acc r hr ⟨ih, h⟩
  refine ⟨ih.finish (status := status) (h r hr).2.1 (by have := (h r hr).2.2; grind), fun x hx => ?_⟩
  have := finish_run acc r status x (Or.inr (h x hx).1) (by grind)
  have := h x hx
  have := h r hr
  clear h hl
  by_cases hxr : x = r <;> grind

theorem Inv.restart {s : State_} (inv : Inv s) : Inv (restartHost s) := by
  have hsame : ∀ r, runOf (loseConnection s) r = runOf s r := by
    intro r
    have : (loseConnection s).runs = s.runs :=
      foldl_keeps (P := fun acc : State_ => acc.runs = s.runs) (by intro acc c _ h; exact h) rfl
    simp [runOf, this]
  refine (inv.lose.lessLate (late := Set.ofList []) (by simp) rfl).finishAll ?_ (Or.inr rfl)
  intro r hr
  have h : isActive (runOf s r) = true ∧ (runOf s r).status ≠ "pending" := by
    simpa using ((List.mem_select _ _ _).mp hr).2
  have := (inv.engine.steady r).attempted
  have : runOf { loseConnection s with late := Set.ofList [] } r = runOf s r := hsame r
  grind

theorem nextEffect_mem {s : State_} (h : Quint.List.length s.effects > 0) : nextEffect s ∈ s.effects := by
  unfold nextEffect
  dsimp only
  have head : ∀ l : _root_.List Effect, Quint.List.length l > 0 → Quint.List.head l ∈ l := by
    intro l hl; cases l <;> simp at *
  split
  case isTrue hc => exact ((List.mem_select _ _ _).mp (head _ (by simpa using hc))).1
  case isFalse => exact head _ h

theorem work_start {s : State_} (hk : (nextEffect s).kind = "start") :
    work s = startTurn { s with effects := Quint.List.select s.effects fun x => decide (x ≠ nextEffect s) }
      (nextEffect s).task := by
  unfold mailboxProtocol.work; simp [hk]

theorem Inv.work {s : State_} (inv : Inv s) (h : Quint.List.length s.effects > 0) : Inv (work s) := by
  have he := nextEffect_mem h
  unfold mailboxProtocol.work
  generalize nextEffect s = e at he
  obtain ⟨kind, r⟩ := e
  have steady := inv.engine.steady r
  have halted := inv.engine.halted r
  have := steady.attempted; have := steady.starts; have := steady.start; have := steady.respond; have := steady.card
  have := steady.toStart
  dsimp only
  split
  case isTrue hk =>
    obtain rfl : kind = "start" := by simpa using hk
    refine inv.change (r := r) ?_ ?_ ?_ ?_ ?_ ?_ ?_ rfl
    · grind
    · grind
    · rfl
    · constructor <;> grind
    · intro h1 h2; have := (halted h1 h2).idle; grind
    · grind
    · dsimp only
      have : r ∈ s.stopped → (runOf s r).attempt = 1 → ¬ Single s r := by
        intro h1 h2 h3; have := (halted h1 h3).idle; grind
      clear halted
      split <;> grind
  split
  case isTrue hk =>
    obtain rfl : kind = "respond" := by simpa using hk
    refine inv.change (r := r) (run := { runOf s r with card := "sent" }) ?_ ?_ ?_ ?_ ?_ ?_ ?_ rfl
    · grind
    · grind
    · rfl
    · constructor <;> grind
    · intro h1 h2; have := (halted h1 h2).idle; grind
    · grind
    · dsimp only
      have : r ∈ s.stopped → ¬ Single s r := by
        intro h1 h3; have := (halted h1 h3).idle; grind
      clear halted
      split <;> grind
  · exact inv.lessEffects (by grind) rfl

/-! ### 宿主机处理一条指令 -/

theorem record_receipt (s : State_) (c receipt x : String) :
    receiptOf (record s c receipt) x = if c = x then receipt else receiptOf s x := by
  simp only [receiptOf, record]; grind

/-- 第一次留下回执：请求还在路上，说明这条指令已派发过，而且尚未结清。 -/
theorem Ledger.record {s t : State_} (inv : Ledger s) {c receipt : String} (hc : c ∈ s.rows)
    (hn : receiptOf s c = "none") (hq : Requested s c) (hr : receipt = "closed" ∨ receipt = "committed")
    (ht : t = mailboxProtocol.record s c receipt) :
    Ledger t ∧ (Lasting (commandOf s c) → Unsettled (rowOf s c)) := by
  have hcmd : ∀ c, commandOf t c = commandOf s c := congrFun (commandOf_same (s := s) (t := t) (by subst ht; rfl))
  have hb : ∀ p c, isBefore t p c = isBefore s p c :=
    fun p => congrFun (congrFun (before_same (s := s) (t := t) (by subst ht; rfl)) p)
  have hrc : ∀ x, receiptOf t x = if c = x then receipt else receiptOf s x := by
    subst ht; exact record_receipt s c receipt
  have hlate : ∀ m ∈ t.late, m ∈ s.late ∧ m.cmd ≠ c := by subst ht; simp [mailboxProtocol.record]
  have hdom : ∀ x, x ∈ t.receipts ↔ x = c ∨ x ∈ s.receipts := by subst ht; simp [mailboxProtocol.record]
  have hrows : t.rows = s.rows := by subst ht; rfl
  have hcalls : t.calls = s.calls := by subst ht; rfl
  have hmail : t.mailbox = s.mailbox := by subst ht; rfl
  clear ht
  obtain ⟨_, _, _, _, hknown, _, _, _, _, untouched, committed, closed, _⟩ := inv
  have here : ¬ (rowOf s c).status = "pending" ∧ ¬ (rowOf s c).status = "cancelled" ∧
      (Lasting (commandOf s c) → (rowOf s c).status ≠ "absent") := by
    have := untouched c hc; grind
  have := hknown c hc
  refine ⟨?_, by grind⟩
  clear this
  constructor
  case known => simpa only [rowOf, hrows] using hknown
  all_goals clear hknown
  all_goals (try simp only [hcmd]) <;> grind

theorem Inv.record {s : State_} (inv : Inv s) {c receipt : String} (hc : c ∈ s.rows) (hn : receiptOf s c = "none")
    (hq : Requested s c) (hr : receipt = "closed" ∨ receipt = "committed" ∧ ((commandOf s c).kind = "submit" →
      (runOf s (commandOf s c).task).status ≠ "none")) : Inv (record s c receipt) := by
  obtain ⟨ledger, unsettled⟩ := inv.ledger.record hc hn hq (hr.imp id And.left) rfl
  have hrc := record_receipt s c receipt
  refine ⟨ledger, ?_⟩
  obtain ⟨steady, ran, born, halted, acted⟩ := inv.engine
  refine ⟨steady, fun p r hp => ?_, fun r h => ?_, fun r h1 h2 => ⟨(halted r h1 h2).idle, fun h p hp => ?_⟩, acted⟩
  · rw [hrc]; have := ran p r hp; have : Submits s p r := hp; intro h
    show (runOf s r).status ≠ "none"
    grind
  · obtain ⟨p, h1, h2, h3⟩ := born r h
    exact ⟨p, h1, by rw [hrc]; grind, h3⟩
  · have := (halted r h1 h2).never h p hp
    have : Submits s p r := hp
    rw [hrc]
    show ¬ Unsettled (rowOf s p) ∧ (rowOf s p).status ≠ "absent" ∧ _
    grind

theorem Inv.close {s : State_} (inv : Inv s) {c : String} (hc : c ∈ s.rows) (hq : Requested s c) :
    Inv (close s c) := by
  unfold mailboxProtocol.close
  split
  case isTrue h => exact inv.record hc (by simpa using h) hq (Or.inl rfl)
  case isFalse => exact inv

/-- 建立一个新任务，并在同一事务里留下回执。 -/
theorem Inv.enqueue {s t : State_} (inv : Inv s) {c : String} {order : _root_.List String} (hc : c ∈ s.rows)
    (hn : receiptOf s c = "none") (hq : Requested s c) (hk : (commandOf s c).kind = "submit")
    (hr : (runOf s (commandOf s c).task).status = "none")
    (ht : t = { mailboxProtocol.record s c "committed" with
      runs := Map.put s.runs (commandOf s c).task { NO_RUN with conv := (commandOf s c).conv, status := "queued" }
      runOrder := order }) : Inv t := by
  obtain ⟨ledger, unsettled⟩ := inv.ledger.record hc hn hq (Or.inr rfl) rfl
  have hrc : ∀ x, receiptOf t x = if c = x then "committed" else receiptOf s x := by
    subst ht; exact record_receipt s c "committed"
  have hrun : ∀ x, runOf t x = if (commandOf s c).task = x then
      { NO_RUN with conv := (commandOf s c).conv, status := "queued" } else runOf s x := by subst ht; grind
  have hcmd : ∀ c, commandOf t c = commandOf s c := congrFun (commandOf_same (s := s) (t := t) (by subst ht; rfl))
  have hsub : ∀ p x, Submits t p x ↔ Submits s p x := by
    intro p x; simp only [Submits, hcmd]; subst ht; rfl
  have single : ∀ r, Single t r ↔ Single s r := by intro r; simp only [Single, hsub]
  have heff : t.effects = s.effects := by subst ht; rfl
  have hst : t.stopped = s.stopped := by subst ht; rfl
  have hac : t.actedAfterStop = s.actedAfterStop := by subst ht; rfl
  have hrow : ∀ x, rowOf t x = rowOf s x := by subst ht; simp [mailboxProtocol.record]
  refine ⟨ledger.frame (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl) (by subst ht; rfl)
    (by subst ht; rfl) (by subst ht; simp), ?_⟩
  clear ht ledger
  have mine : Submits s c (commandOf s c).task := ⟨hc, hk, rfl⟩
  obtain ⟨steady, ran, born, halted, acted⟩ := inv.engine
  refine ⟨fun r => ?_, fun p r hp h => ?_, fun r h => ?_, fun r h1 h2 => ?_, fun r h => ?_⟩
  · rw [hrun, heff]
    split
    case isTrue h =>
      obtain ⟨_, _, _, _, _, _⟩ := steady r
      subst h
      constructor <;> grind [NO_RUN]
    case isFalse => exact steady r
  · rw [hrun]; rw [hrc] at h; have := ran p r ((hsub p r).mp hp); grind
  · rw [hrun] at h ⊢
    simp only [hsub, hrc, hcmd]
    split
    case isTrue h => exact ⟨c, h ▸ mine, by simp, rfl⟩
    case isFalse hne =>
      obtain ⟨p, h1, h2, h3⟩ := born r (by grind)
      exact ⟨p, h1, by grind, h3⟩
  · -- 停止已经生效的任务不会再被提交：它的提交早已结清。
    rw [single] at h2
    rw [hst] at h1
    have old := halted r h1 h2
    have hne : (commandOf s c).task ≠ r := by
      rintro rfl
      exact (old.never hr c mine).1 (unsettled (.submit hk))
    refine ⟨by rw [hrun]; simpa [hne] using old.idle, fun h p hp => ?_⟩
    rw [hrun] at h
    have hp := (hsub p r).mp hp
    have := old.never (by simpa [hne] using h) p hp
    rw [hrow, hrc]
    grind
  · rw [single]; exact acted r (hac ▸ h)

/-- 停止与它的目标。 -/
theorem Inv.halt {s t : State_} (inv : Inv s) {r : String} (h : Single s r → Halted s r)
    (ht : t = { s with stopped := Set.union s.stopped (Set.ofList [r]) }) : Inv t := by
  subst ht
  refine ⟨inv.ledger.frame rfl rfl rfl rfl rfl (by simp), ?_⟩
  obtain ⟨steady, ran, born, halted, acted⟩ := inv.engine
  refine ⟨steady, ran, born, fun x h1 h2 => ?_, acted⟩
  have : Halted s x := by
    rcases (Set.mem_union x _ _).mp h1 with h1 | h1
    · exact halted x h1 h2
    · obtain rfl : x = r := by simpa using h1
      exact h h2
  exact ⟨this.idle, this.never⟩

/-- 宿主机的应答送到网关。 -/
theorem Inv.answer {s t : State_} (inv : Inv s) {c : String} {call : Call} (hc : c ∈ s.rows)
    (hop : (callOf s c).op ≠ "none")
    (ha : call.reply = "committed" ∧ receiptOf s c = "committed" ∨
      (call.reply = "expired" ∨ call.reply = "orphan" ∨ call.reply = "closed") ∧ receiptOf s c = "closed" ∨
      call.reply = "refused" ∧ ¬ Lasting (commandOf s c)) (hsame : call.op = (callOf s c).op)
    (ht : t = { s with calls := Map.put s.calls c call }) : Inv t := by
  have hb : ∀ p c, isBefore t p c = isBefore s p c := fun p => congrFun (congrFun (before_same (s := s) (t := t) (by subst ht; rfl)) p)
  relay inv []

theorem mem_ite_append {b : Prop} [Decidable b] {l : List Effect} {i e : Effect} :
    e ∈ (if b then l else l ++ [i]) ↔ e ∈ l ∨ ¬ b ∧ e = i := by split <;> simp [*]

/-- `stopRun` 只动这个会话里还在执行或排队、并且没有重试过的任务。 -/
theorem stop_guard (run : Run) (conv : String) :
    ¬ (decide (run.conv ≠ conv) || !(isActive run || decide (run.status = "queued")) || decide (run.attempt > 1)) =
      true ↔ run.conv = conv ∧ (isActive run = true ∨ run.status = "queued") ∧ run.attempt ≤ 1 := by
  cases isActive run <;> simp [and_assoc]

theorem Inv.stop {s : State_} (inv : Inv s) (conv r : String) : Inv (stopRun s conv r) := by
  have steady := inv.engine.steady r
  have halted := inv.engine.halted r
  have := steady.attempted; have := steady.starts; have := steady.start; have := steady.respond
  unfold mailboxProtocol.stopRun
  dsimp only
  split
  · exact inv
  case isFalse h =>
    have h := (stop_guard (runOf s r) conv).mp h
    split
    · exact inv.finish (by grind) (Or.inr (Or.inl rfl))
    · refine inv.change (r := r) ?_ ?_ ?_ ?_ ?_ ?_ (by grind) rfl
      · grind
      · grind
      · rfl
      · constructor <;> (try simp only [mem_ite_append]) <;> grind
      · grind
      · simp only [mem_ite_append]; grind

/-- 停止之后，它的目标要么不在这个会话，要么已经停下、正在停，或者已经重试过。 -/
theorem stopRun_idle (s : State_) (conv r : String) (hconv : (runOf s r).conv = conv) :
    ((runOf s r).status = "none" → runOf (stopRun s conv r) r = runOf s r) ∧
    ((runOf (stopRun s conv r) r).status = "none" → (runOf s r).status = "none") ∧
    ((runOf (stopRun s conv r) r).status = "queued" ∨ (runOf (stopRun s conv r) r).status = "pending" ∨
      (runOf (stopRun s conv r) r).status = "starting" ∨ (runOf (stopRun s conv r) r).status = "running" ∨
      (runOf (stopRun s conv r) r).status = "waiting" → 1 < (runOf (stopRun s conv r) r).attempt) := by
  have fin := (finish_run s r "interrupted" r (Or.inl rfl) (by decide)).2 rfl
  unfold stopRun
  dsimp only
  split
  case isTrue h =>
    have h := fun h' => (stop_guard (runOf s r) conv).mpr h' h
    grind
  case isFalse h =>
    have h := (stop_guard (runOf s r) conv).mp h
    split
    · grind
    · simp only [runOf, Map.get_put_self]; grind

theorem stopRun_frame (s : State_) (conv r : String) :
    (stopRun s conv r).scenario = s.scenario ∧ (stopRun s conv r).rows = s.rows ∧
    (stopRun s conv r).calls = s.calls ∧ (stopRun s conv r).late = s.late ∧
    (stopRun s conv r).mailbox = s.mailbox ∧ (stopRun s conv r).receipts = s.receipts := by
  have (u : State_) (c : String) : (promote u c).scenario = u.scenario ∧ (promote u c).rows = u.rows ∧
      (promote u c).calls = u.calls ∧ (promote u c).late = u.late ∧ (promote u c).mailbox = u.mailbox ∧
      (promote u c).receipts = u.receipts := by
    rcases promote_cases u c with h | ⟨_, _, h⟩ <;> rw [h] <;> simp [mailboxProtocol.spawn]
  unfold stopRun
  dsimp only
  split
  · simp
  split
  · exact this _ _
  · simp

/-- 网关将要收到的应答与回执相符。 -/
abbrev Answers (s : State_) (c reply : String) : Prop :=
  reply = "committed" ∧ receiptOf s c = "committed" ∨
  (reply = "expired" ∨ reply = "orphan" ∨ reply = "closed") ∧ receiptOf s c = "closed" ∨
  reply = "refused" ∧ ¬ Lasting (commandOf s c)

/-- 宿主机处理一条指令之后：规律仍然成立，应答属实，网关一侧原样未动。 -/
structure Handles (s : State_) (c : String) (done : Handled) : Prop where
  inv : Inv done.state
  answers : Answers done.state c done.reply
  rows : done.state.rows = s.rows
  calls : done.state.calls = s.calls
  late : ∀ m ∈ done.state.late, m ∈ s.late

theorem Handles.closing {s : State_} (inv : Inv s) {c reply : String} (hc : c ∈ s.rows) (hq : Requested s c)
    (hn : receiptOf s c ≠ "committed") (hr : reply = "expired" ∨ reply = "orphan") :
    Handles s c ⟨reply, mailboxProtocol.close s c⟩ := by
  refine ⟨inv.close hc hq, ?_, ?_, ?_, ?_⟩
  · have := inv.ledger.receipt c hc
    have : receiptOf (mailboxProtocol.close s c) c = "closed" := by
      unfold mailboxProtocol.close
      have := record_receipt s c "closed" c
      split <;> grind
    grind
  all_goals unfold mailboxProtocol.close; split <;> simp +contextual [mailboxProtocol.record]

/-- 提交一条指令：先做完它要做的事，再留下回执。 -/
theorem Handles.committing {s u : State_} (inv : Inv u) {c : String} (hc : c ∈ s.rows) (hq : Requested s c)
    (hn : receiptOf s c = "none") (hsc : u.scenario = s.scenario) (hrows : u.rows = s.rows)
    (hcalls : u.calls = s.calls) (hlate : u.late = s.late) (hrc : u.receipts = s.receipts)
    (hk : (commandOf s c).kind = "submit" → (runOf u (commandOf s c).task).status ≠ "none") :
    Handles s c ⟨"committed", commit u c⟩ := by
  have hcmd := commandOf_same hsc
  refine ⟨inv.record (hrows ▸ hc) (by simpa [receiptOf, hrc] using hn) (by rw [Requested, callOf, hcalls, hlate]; exact hq)
    (Or.inr ⟨rfl, by simpa [hcmd] using hk⟩), ?_, hrows, hcalls, ?_⟩
  · have := record_receipt u c "committed" c
    exact Or.inl ⟨rfl, this.trans (ite_eq_left rfl)⟩
  · simp +contextual [commit, mailboxProtocol.record, hlate]

theorem Inv.stopping {s : State_} (inv : Inv s) {c : String} (hc : c ∈ s.rows) (hq : Requested s c)
    (hk : (commandOf s c).kind = "stop") :
    let u := stopRun s (commandOf s c).conv (commandOf s c).task
    Inv { u with stopped :=
      if stopCovers s c = true then Set.union s.stopped (Set.ofList [(commandOf s c).task]) else s.stopped } := by
  intro u
  have iu : Inv u := inv.stop _ _
  have hstop : u.stopped = s.stopped := by
    have (v : State_) (c : String) : (mailboxProtocol.promote v c).stopped = v.stopped := by
      rcases promote_cases v c with h | ⟨_, _, h⟩ <;> rw [h] <;> simp [mailboxProtocol.spawn]
    show (stopRun _ _ _).stopped = _
    unfold stopRun
    dsimp only
    split
    · rfl
    split
    · exact this _ _
    · rfl
  split
  case isFalse => rw [← hstop]; exact iu
  case isTrue hcov =>
    rw [← hstop]
    refine iu.halt (r := (commandOf s c).task) (fun single => ?_) rfl
    obtain ⟨hsc, hrows, hcalls, hlate, hmail, hrc⟩ := stopRun_frame s (commandOf s c).conv (commandOf s c).task
    have hcmd : commandOf u = commandOf s := commandOf_same hsc
    have single : Single s (commandOf s c).task := by
      simpa only [Single, Submits, hcmd, show u.rows = s.rows from hrows] using single
    -- 停止之前，同一任务的提交都已结清；已提交的必有任务，而且在同一个会话。
    have cleared := inv.ledger.cleared c hc hk hq
    obtain ⟨steady, ran, born, halted, acted⟩ := inv.engine
    have covers : ((runOf s (commandOf s c).task).status ≠ "none" ∧
        (runOf s (commandOf s c).task).conv = (commandOf s c).conv) ∨
        ∃ p ∈ s.rows, commandOf s p = { commandOf s c with kind := "submit" } ∧ isBefore s p c = true := by
      simp only [stopCovers, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq, Set.exists_eq_true, Map.mem_keys]
        at hcov
      exact hcov.imp (fun h => ⟨h.1, h.2⟩) id
    have target : (runOf s (commandOf s c).task).conv = (commandOf s c).conv ∨ ¬ Exists (runOf s (commandOf s c).task) := by
      rcases covers with h | ⟨p, hp, hcp, hb⟩
      · exact Or.inl h.2
      · refine Classical.or_iff_not_imp_right.mpr fun h => ?_
        obtain ⟨q, hq, _, hconv⟩ := born _ (Classical.not_not.mp h)
        obtain rfl := single p q ⟨hp, by rw [hcp], by rw [hcp]⟩ hq
        rw [← hconv, hcp]
    have after : ((runOf u (commandOf s c).task).status = "none" → (runOf s (commandOf s c).task).status = "none") ∧
        ((runOf u (commandOf s c).task).status = "queued" ∨ (runOf u (commandOf s c).task).status = "pending" ∨
          (runOf u (commandOf s c).task).status = "starting" ∨ (runOf u (commandOf s c).task).status = "running" ∨
          (runOf u (commandOf s c).task).status = "waiting" → 1 < (runOf u (commandOf s c).task).attempt) := by
      rcases target with h | h
      · exact (stopRun_idle s _ _ h).2
      · have : u = s := by
          show stopRun _ _ _ = _
          unfold stopRun
          dsimp only
          split
          · rfl
          case isFalse hn => have := (stop_guard _ _).mp hn; grind
        rw [this]; grind
    refine ⟨after.2, fun hnone p hp => ?_⟩
    have hp : Submits s p (commandOf s c).task := by
      simpa only [Submits, hcmd, show u.rows = s.rows from hrows] using hp
    have hnone := after.1 hnone
    have hrc' : receiptOf u p = receiptOf s p := by rw [receiptOf, hrc]
    have hrow' : rowOf u p = rowOf s p := by rw [rowOf, hrows]
    rw [hrc', hrow']
    rcases covers with h | ⟨q, hq, hcq, hb⟩
    · exact absurd hnone h.1
    · obtain rfl := single p q hp ⟨hq, by rw [hcq], by rw [hcq]⟩
      exact ⟨cleared p hq (by rw [hcq]) (by rw [hcq]) (by rw [hcq]) hb, (inv.ledger.listed p (before_mem hb).1).2,
        fun h => ran p _ hp h hnone⟩

theorem promote_commit (s : State_) (c conv : String) : commit (promote s conv) c = promote (commit s c) conv := by
  unfold promote
  exact apply_ite (fun u => commit u c) _ _ _

theorem Inv.handle {s : State_} (inv : Inv s) {c op : String} {overdue : Bool} (hc : c ∈ s.rows)
    (hq : Requested s c) : Handles s c (handle s c op overdue) := by
  have same : ∀ reply, Answers s c reply → Handles s c ⟨reply, s⟩ := fun _ h => ⟨inv, h, rfl, rfl, by simp⟩
  have hrc := inv.ledger.receipt c hc
  unfold mailboxProtocol.handle
  split
  case isFalse =>
    unfold handleReconcile
    split
    case isTrue h => exact same _ (Or.inl ⟨rfl, by simpa using h⟩)
    case isFalse h => exact .closing inv hc hq (by simpa using h) (Or.inl rfl)
  unfold handleConsume
  dsimp only
  split
  case isTrue h => exact same _ (Or.inl ⟨rfl, by simpa using h⟩)
  case isFalse hn =>
  have hn : receiptOf s c ≠ "committed" := by simpa using hn
  split
  · exact .closing inv hc hq hn (by split <;> simp)
  split
  · exact .closing inv hc hq hn (Or.inr rfl)
  split
  case isTrue h => exact same _ (Or.inr (Or.inl ⟨by simp, by simpa using h⟩))
  case isFalse hcl =>
  have hn : receiptOf s c = "none" := by
    have hcl : receiptOf s c ≠ "closed" := by simpa using hcl
    grind
  split
  case isTrue hk =>
    have hk : (commandOf s c).kind = "create" := by simpa using hk
    refine .committing (u := { s with convs := Set.union s.convs (Set.ofList [(commandOf s c).conv]) }) ⟨inv.ledger.frame rfl rfl rfl rfl rfl (by simp),
      inv.engine.relay ⟨rfl, rfl, rfl, rfl, rfl, rfl, by simp, by grind⟩⟩ hc hq hn rfl rfl rfl rfl rfl (by simp [hk])
  split
  case isTrue hk =>
    have hk : (commandOf s c).kind = "submit" := by simpa using hk
    split
    case isTrue hr =>
      have hr : (runOf s (commandOf s c).task).status = "none" := by simpa using hr
      rw [promote_commit]
      have enq := (inv.enqueue (order := s.runOrder ++ [(commandOf s c).task]) hc hn hq hk hr rfl).promote
        (commandOf s c).conv
      refine ⟨enq, ?_, ?_, ?_, ?_⟩
      all_goals
        dsimp only
        rcases promote_cases (commit { s with
          runs := Map.put s.runs (commandOf s c).task { NO_RUN with conv := (commandOf s c).conv, status := "queued" }
          runOrder := s.runOrder ++ [(commandOf s c).task] } c) (commandOf s c).conv with h | ⟨_, _, h⟩ <;> rw [h]
      any_goals rfl
      any_goals simp +contextual [commit, mailboxProtocol.record, mailboxProtocol.spawn, Answers, receiptOf]
    case isFalse hr =>
      exact .committing inv hc hq hn rfl rfl rfl rfl rfl (fun _ => by simpa using hr)
  split
  case isTrue hk =>
    have hk : (commandOf s c).kind = "stop" := by simpa using hk
    have stop := inv.stopping hc hq hk
    obtain ⟨hsc, hrows, hcalls, hlate, hmail, hrc⟩ := stopRun_frame s (commandOf s c).conv (commandOf s c).task
    exact .committing stop hc hq hn hsc hrows hcalls hlate hrc (by simp [hk])
  split
  case isTrue hk hs ho =>
    have ho : (runOf s (commandOf s c).task).card = "open" := by
      simp only [Bool.and_eq_true, decide_eq_true_eq] at ho; exact ho.1
    have hk : (commandOf s c).kind ≠ "submit" := by simpa using hk
    have steady := inv.engine.steady (commandOf s c).task
    have halted := inv.engine.halted (commandOf s c).task
    have := steady.attempted; have := steady.starts; have := steady.start; have := steady.respond; have := steady.card
    refine .committing (u := { s with runs := _, effects := _ }) (inv.change (r := (commandOf s c).task)
      (run := { runOf s (commandOf s c).task with card := "accepted" }) ?_ ?_ ?_ ?_ ?_ ?_ ?_ rfl) hc hq hn rfl rfl rfl
      rfl rfl (by simp [hk])
    · grind
    · grind
    · rfl
    · constructor <;> grind
    · intro h1 h2; have := (halted h1 h2).idle; grind
    · grind
    · grind
  case isFalse h1 h2 h3 _ =>
    have hk : ¬ Lasting (commandOf s c) := by
      simp at h1 h2 h3; simp [Lasting, h1, h2, h3]
    exact same _ (Or.inr (Or.inr ⟨rfl, hk⟩))

/-! ### 每一步 -/

theorem get_mapBy_or (ids : Set String) (run : Run) (r : String) :
    Map.get (Map.mapBy ids fun _ => run) r = run ∨ Map.get (Map.mapBy ids fun _ => run) r = default := by
  by_cases h : r ∈ ids
  · left; simp [h]
  · right
    rw [Map.get, Std.ExtTreeMap.getD_eq_fallback]
    simpa using h

theorem Inv.initial {scenario : Scenario} : Inv (initialState scenario) := by
  have run : ∀ r, runOf (initialState scenario) r = NO_RUN ∨ runOf (initialState scenario) r = default :=
    fun r => get_mapBy_or _ _ r
  have hd : (default : Run).status = "" ∧ (default : Run).starts = 0 ∧ (default : Run).attempt = 0 ∧
      (default : Run).card = "" := ⟨rfl, rfl, rfl, rfl⟩
  constructor
  · constructor <;> (try simp only [initialState]) <;> grind [NO_ROW, NO_CALL]
  · refine ⟨fun r => ?_, fun p r hp h => ?_, fun r h => ?_, by simp [initialState], by simp [initialState]⟩
    · have := run r
      have : (initialState scenario).effects = [] := rfl
      constructor <;> grind [NO_RUN]
    · have : receiptOf (initialState scenario) p = "none" := by
        have := hp.1; simp only [initialState] at this ⊢; grind
      grind
    · have := run r; grind [NO_RUN]

/-- 已登记为开始派发，引擎却没有收到：启动次数退回去，其余不变。 -/
theorem Inv.unreached {s t : State_} (inv : Inv (mailboxProtocol.work s)) (h : Quint.List.length s.effects > 0)
    (hk : (nextEffect s).kind = "start") (ht : t = { mailboxProtocol.work s with
      runs := Map.setBy (mailboxProtocol.work s).runs (nextEffect s).task fun task => { task with starts := task.starts - 1 } })
    (old : 0 ≤ (runOf s (nextEffect s).task).starts) : Inv t := by
  have steady := inv.engine.steady (nextEffect s).task
  have halted := inv.engine.halted (nextEffect s).task
  have hrun : runOf (mailboxProtocol.work s) (nextEffect s).task = { runOf s (nextEffect s).task with
      status := "starting", starts := (runOf s (nextEffect s).task).starts + 1 } := by
    rw [work_start hk]; simp [runOf, startTurn]
  refine inv.change (r := (nextEffect s).task) (acted := (mailboxProtocol.work s).actedAfterStop)
    (effects := (mailboxProtocol.work s).effects) ?_ ?_ ?_ ?_ ?_ ?_ ?_ ht
  · rw [hrun]; grind
  · show Exists { runOf (mailboxProtocol.work s) _ with starts := _ }; rw [hrun]; grind
  · rfl
  · obtain ⟨_, _, _, _, _, _⟩ := steady
    constructor <;> grind
  · intro h1 h2; exact (halted h1 h2).idle
  · grind
  · grind

set_option maxHeartbeats 4000000 in
/-- 每一步都保住这些规律。 -/
theorem Inv.step {SCENARIOS} {th : Theory SCENARIOS} {s t : State (FieldAbstractType SCENARIOS)} (inv : Inv s.s)
    (h : Step th s t) : Inv t.s := by
  have keys : ∀ c, c ∈ Map.keys s.s.rows → c ∈ s.s.rows := by simp
  have called : ∀ c, c ∈ Map.keys s.s.calls → c ∈ s.s.rows := by simp [inv.ledger.calls]
  cases h
  case Submit c hc h => exact inv.submit (keys c hc) h
  case Resend => exact inv
  case Cancel c hc h =>
    have := inv.ledger.untouched c (keys c hc) (Or.inl h)
    exact (inv.conclude (status := "cancelled") (keys c hc) (Or.inr (Or.inr ⟨rfl, this⟩)) rfl).dispatch
  case Connect => exact inv.connect
  case Disconnect => exact inv.lose
  case GatewayCrash => exact inv.crash
  case StayOffline => exact inv.relabel (online := s.s.online) (by simp) (by grind) rfl
  case HostHandles c hc hop hr =>
    have hc := called c hc
    have done := inv.handle (op := (Map.get s.s.calls c).op) (overdue := (Map.get s.s.rows c).overdue) hc (Or.inl hop)
    generalize mailboxProtocol.handle s.s c _ _ = d at done
    exact done.inv.answer (by rw [done.rows]; exact hc) (by rw [callOf, done.calls]; exact hop) done.answers (by rw [callOf, done.calls]) rfl
  case HostHandlesLate m hm =>
    have hc := inv.ledger.late m hm
    exact (inv.handle (op := m.op) (overdue := m.overdue) hc (Or.inr ⟨m, hm, rfl⟩)).inv.lessLate (by simp; grind) rfl
  case GatewayReceives c hc h => exact inv.receive (called c hc) h
  case Tick => exact inv.tick
  case Work h _ => exact inv.work h
  case HostCrash => exact inv.restart
  case CrashWhileWorking reached _ h _ hk =>
    have he := nextEffect_mem h
    have after := inv.work h
    apply Inv.restart
    split
    · exact after
    · exact after.unreached h hk rfl (inv.engine.steady _).starts.1
  case TurnStarted r hr hs ht =>
    have hs : (runOf s.s r).status = "starting" ∨ (runOf s.s r).status = "cancelling" := by simpa using hs
    have steady := inv.engine.steady r
    have halted := inv.engine.halted r
    have := steady.attempted; have := steady.starts; have := steady.start; have := steady.respond
    have := steady.card
    refine inv.change (r := r) ?_ ?_ ?_ ?_ ?_ ?_ ?_ rfl
    · grind
    · grind
    · rfl
    · constructor <;> grind
    · intro h1 h2; have := (halted h1 h2).idle; grind
    · grind
    · grind
  case AskApproval r hr hs hcard hat c hc hcmd =>
    have steady := inv.engine.steady r
    have halted := inv.engine.halted r
    have := steady.starts; have := steady.start; have := steady.respond
    refine inv.change (r := r) ?_ ?_ ?_ ?_ ?_ ?_ ?_ rfl
    · grind
    · grind
    · rfl
    · constructor <;> grind
    · intro h1 h2; have := (halted h1 h2).idle; grind
    · grind
    · grind
  case TurnFinished r status hr hst ht ha =>
    exact inv.finish (by grind) (by simp at hst; grind)
  case EarlyStopTimeout status hst h =>
    refine inv.finishAll (fun r hr => ?_) (by simpa using hst)
    have h := ((List.mem_select _ _ _).mp hr).2
    have := (inv.engine.steady r).attempted
    grind
  case Retry r hr hs _ => exact inv.spawn (Or.inr hs)

theorem reachable_inv : ∀ {SCENARIOS} (th : Theory SCENARIOS) s,
    (relationalTransitionSystem SCENARIOS).reachable th s → Inv s.s :=
  reachable_induction (fun _ s => Inv s.s) (fun _ _ _ h => by cases h; exact Inv.initial) fun _ _ _ _ inv h => inv.step h

theorem startsAtMostOncePerAttempt_holds : holds% startsAtMostOncePerAttempt := by
  intro _ th s h
  have inv := (reachable_inv th s h).engine.steady
  have : ∀ r ∈ s.s.runs, (runOf s.s r).starts ≤ (runOf s.s r).attempt := fun r _ => (inv r).starts.2
  simp [startsAtMostOncePerAttempt]
  exact this

theorem stopIsFinal_holds : holds% stopIsFinal := by
  intro _ th s h
  have inv := (reachable_inv th s h).engine.acted
  have : ∀ r ∈ s.s.actedAfterStop, 1 < Set.size (Set.filter (Map.keys s.s.rows) fun c =>
      decide ((commandOf s.s c).kind = "submit") && decide ((commandOf s.s c).task = r)) := by
    intro r hr
    have hn := inv r hr
    simp only [Single, Classical.not_forall] at hn
    obtain ⟨p, q, hp, hq, hpq⟩ := hn
    have := Set.size_le_of_subseteq (s := Set.ofList [p, q]) (t := Set.filter (Map.keys s.s.rows) fun c =>
      decide ((commandOf s.s c).kind = "submit") && decide ((commandOf s.s c).task = r)) (by
        intro x hx; simp at hx; grind)
    rw [Set.size_ofList (by simpa using hpq)] at this
    simp at this; omega
  simp only [Int.lt_iff_add_one_le] at this
  simp [stopIsFinal]
  exact this

theorem settledOutcomeIsTrue_holds : holds% settledOutcomeIsTrue := by
  intro _ th s h
  have inv := (reachable_inv th s h).ledger
  have : ∀ c ∈ s.s.rows, ((rowOf s.s c).status = "committed" → receiptOf s.s c = "committed") ∧
      ((rowOf s.s c).status = "expired" ∨ (rowOf s.s c).status = "rejected" ∨ (rowOf s.s c).status = "cancelled" →
        ¬ receiptOf s.s c = "committed") := by
    intro c hc
    have := inv.committed c hc; have := inv.closed c hc; have := inv.untouched c hc
    grind
  simp [settledOutcomeIsTrue]
  exact this

/-! ### 名额 -/

/-- 占着一个名额。 -/
abbrev Holding (s : State_) (c : String) : Prop := (rowOf s c).status = "claimed" ∧ 0 < (rowOf s c).lease

abbrev laneOf (s : State_) (c : String) : Bool := isOrdered (commandOf s c)

abbrev slotsOf (s : State_) (lane : Bool) : Int :=
  if lane = true then s.scenario.orderedSlots else s.scenario.controlSlots

theorem hasSlot_iff (s : State_) (c : String) :
    hasSlot s c = true ↔ inFlight s (laneOf s c) < slotsOf s (laneOf s c) := by
  unfold hasSlot laneOf slotsOf
  cases h : isOrdered (commandOf s c) <;> simp

/-- 占着某条车道名额的指令。 -/
def holders (s : State_) (lane : Bool) : Set String :=
  Set.filter (Map.keys s.rows) fun c => decide ((rowOf s c).status = "claimed") &&
    decide ((rowOf s c).lease > 0) && decide (isOrdered (commandOf s c) = lane)

theorem inFlight_eq (s : State_) (lane : Bool) : inFlight s lane = Set.size (holders s lane) := rfl

theorem mem_holders (s : State_) (lane : Bool) (c : String) :
    c ∈ holders s lane ↔ c ∈ s.rows ∧ Holding s c ∧ laneOf s c = lane := by
  simp [holders, and_assoc]

theorem inFlight_mono {s t : State_} (lane : Bool)
    (h : ∀ c, c ∈ holders s lane → c ∈ holders t lane) : inFlight s lane ≤ inFlight t lane := by
  rw [inFlight_eq, inFlight_eq]; exact Set.size_le_of_subseteq h

/-- 至多多了 `c` 一条。 -/
theorem inFlight_add {s t : State_} {lane : Bool} {c : String}
    (h : ∀ x, x ∈ holders t lane → x ∈ holders s lane ∨ x = c) : inFlight t lane ≤ inFlight s lane + 1 := by
  rw [inFlight_eq, inFlight_eq]
  have h1 := Set.size_le_of_subseteq (s := holders t lane) (t := Std.ExtTreeSet.insert (holders s lane) c) (by
    intro x hx; rw [Std.ExtTreeSet.mem_insert, Std.LawfulEqCmp.compare_eq_iff_eq]; have := h x hx; grind)
  have h2 := Std.ExtTreeSet.size_insert_le (t := holders s lane) (k := c)
  simp only [Set.size_eq] at h1 ⊢; omega

/-- `c` 让出了名额，别的没有增加。 -/
theorem inFlight_drop {s t : State_} {lane : Bool} {c : String} (hc : c ∈ holders s lane)
    (h : ∀ x, x ∈ holders t lane → x ∈ holders s lane ∧ x ≠ c) : inFlight t lane + 1 ≤ inFlight s lane := by
  have := inFlight_add (s := t) (t := t) (lane := lane) (c := c) (fun x hx => Or.inl hx)
  rw [inFlight_eq, inFlight_eq]
  have hn : c ∉ holders t lane := fun hx => (h c hx).2 rfl
  have h1 := Set.size_le_of_subseteq (s := Std.ExtTreeSet.insert (holders t lane) c) (t := holders s lane) (by
    intro x hx; rw [Std.ExtTreeSet.mem_insert, Std.LawfulEqCmp.compare_eq_iff_eq] at hx; have := h x; grind)
  have h2 := Std.ExtTreeSet.size_insert (t := holders t lane) (k := c)
  have hn : Std.ExtTreeSet.contains (holders t lane) c = false := by
    rw [← Bool.not_eq_true, Std.ExtTreeSet.contains_iff_mem]; exact hn
  rw [hn] at h2
  simp only [Bool.false_eq_true, ite_false] at h2
  simp only [Set.size_eq] at h1 ⊢; omega

theorem exists_holder {s : State_} {lane : Bool} (h : 0 < inFlight s lane) : ∃ c, c ∈ holders s lane := by
  rw [inFlight_eq] at h
  refine Classical.byContradiction fun hn => ?_
  have := Set.size_le_of_subseteq (s := holders s lane) (t := Set.ofList []) (fun x hx => absurd ⟨x, hx⟩ hn)
  rw [Set.size_ofList (by simp)] at this
  simp at this; omega

/-! ### 派发 -/

/-- 派发前后：要么原样，要么是一条就绪的、没有租约的指令得到了认领。 -/
structure Dispatched (s t : State_) : Prop where
  scenario : t.scenario = s.scenario
  mailbox : t.mailbox = s.mailbox
  online : t.online = s.online
  late : t.late = s.late
  convs : t.convs = s.convs
  receipts : t.receipts = s.receipts
  stopped : t.stopped = s.stopped
  rows : ∀ c, c ∈ t.rows ↔ c ∈ s.rows
  each : ∀ c, rowOf t c = rowOf s c ∧ callOf t c = callOf s c ∨
    (c ∈ s.mailbox ∧ Unsettled (rowOf s c) ∧ (rowOf s c).lease = 0 ∧ isReady s c = true) ∧
    rowOf t c = { rowOf s c with status := "claimed", lease := 3 } ∧
    (callOf t c).reply = "" ∧
    (callOf t c).op = if offlineAllowed (commandOf s c) = true then "consume" else "reconcile"
  slots : ∀ lane, inFlight s lane ≤ slotsOf s lane → inFlight t lane ≤ slotsOf s lane

/-- 派发一条：名额只增不减。 -/
structure Grows (s t : State_) : Prop where
  holds : ∀ c, Holding s c → Holding t c
  calls : ∀ c, (callOf s c).op ≠ "none" → (callOf t c).op ≠ "none"
  scenario : t.scenario = s.scenario
  rows : ∀ c, c ∈ t.rows ↔ c ∈ s.rows

abbrev dispatchOne (s acc : State_) (c : String) : State_ :=
  let row := Map.get s.rows c
  if (isUnsettled row && decide (row.lease = 0) && isReady s c && hasSlot acc c) = true then
    mailboxProtocol.call acc c (if offlineAllowed (commandOf s c) = true then "consume" else "reconcile") false
  else acc

theorem dispatchReady_eq {s : State_} (h : s.online = true) :
    dispatchReady s = Quint.List.foldl s.mailbox s (dispatchOne s) := by
  unfold dispatchReady; rw [h]; rfl

theorem Grows.hasSlot {s t : State_} (h : Grows s t) {c : String} (hs : hasSlot s c ≠ true) : hasSlot t c ≠ true := by
  rw [Ne, hasSlot_iff] at hs ⊢
  have hcmd := commandOf_same h.scenario
  have := inFlight_mono (s := s) (t := t) (laneOf s c) (by
    intro x; simp only [mem_holders, laneOf, hcmd, h.rows]; have := h.holds x; grind)
  simp only [laneOf, slotsOf, hcmd, h.scenario] at *
  omega

theorem dispatchOne_grows (s acc : State_) {c : String} (hc : c ∈ acc.rows) : Grows acc (dispatchOne s acc c) := by
  unfold dispatchOne; dsimp only; split
  · refine ⟨?_, ?_, rfl, ?_⟩
    · intro d h; simp only [Holding, rowOf, mailboxProtocol.call, LEASE_TICKS] at *; grind
    · intro d h; simp only [callOf, mailboxProtocol.call] at *; grind
    · intro d; simp only [mailboxProtocol.call]; grind
  · exact ⟨fun _ h => h, fun _ h => h, rfl, fun _ => Iff.rfl⟩

theorem Dispatched.one {s acc : State_} (h : Dispatched s acc) {c : String} (hc : c ∈ s.mailbox) (hr : c ∈ s.rows) :
    Dispatched s (dispatchOne s acc c) := by
  unfold dispatchOne; dsimp only; split
  case isFalse => exact h
  case isTrue ho =>
    simp only [Bool.and_eq_true, decide_eq_true_eq, isUnsettled_iff] at ho
    obtain ⟨⟨⟨hu, hl⟩, hready⟩, hslot⟩ := ho
    have hcmd := commandOf_same h.scenario
    have each := h.each
    have hrow := h.rows
    refine ⟨h.scenario, h.mailbox, h.online, h.late, h.convs, h.receipts, h.stopped, ?_, ?_, ?_⟩
    · intro d; simp only [mailboxProtocol.call]; grind
    · intro d
      by_cases hd : c = d
      · subst hd
        refine Or.inr ⟨⟨hc, hu, hl, hready⟩, ?_, ?_, ?_⟩
        · have := each c
          simp only [rowOf, mailboxProtocol.call, Map.get_put_self, LEASE_TICKS] at this ⊢; grind
        · simp [callOf, mailboxProtocol.call]
        · simp [callOf, mailboxProtocol.call]
      · have := each d
        simpa only [rowOf, callOf, mailboxProtocol.call, Map.get_put_of_ne _ hd] using this
    · intro lane hlane
      have before := h.slots lane hlane
      rw [hasSlot_iff] at hslot
      simp only [laneOf, slotsOf, hcmd, h.scenario] at hslot
      have member : ∀ x, x ∈ holders (mailboxProtocol.call acc c
          (if offlineAllowed (commandOf s c) = true then "consume" else "reconcile") false) lane →
          x ∈ holders acc lane ∨ x = c ∧ isOrdered (commandOf s c) = lane := by
        intro x; simp only [mem_holders, laneOf, Holding, rowOf, commandOf, mailboxProtocol.call, h.scenario]
        grind
      by_cases hlc : isOrdered (commandOf s c) = lane
      · have := inFlight_add (lane := lane) (c := c) (fun x hx => (member x hx).imp id And.left)
        subst hlc; simp only [slotsOf] at *; omega
      · have := inFlight_mono (lane := lane) (fun x hx => (member x hx).resolve_right fun h => hlc h.2)
        omega

theorem Dispatched.refl (s : State_) : Dispatched s s :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, fun _ => Iff.rfl, fun _ => Or.inl ⟨rfl, rfl⟩, fun _ h => h⟩

/-- 逐条派发时，已经派发过的前缀里每一条都得到了该得的。 -/
theorem fold_dispatch {s : State_} (hl : ∀ c ∈ s.mailbox, c ∈ s.rows) (l : _root_.List String) :
    ∀ acc, (∀ c ∈ l, c ∈ s.mailbox) → Dispatched s acc →
      Dispatched s (Quint.List.foldl l acc (dispatchOne s)) ∧ Grows acc (Quint.List.foldl l acc (dispatchOne s)) ∧
      ∀ c ∈ l, Unsettled (rowOf s c) → (rowOf s c).lease = 0 → isReady s c = true →
        Holding (Quint.List.foldl l acc (dispatchOne s)) c ∨ hasSlot (Quint.List.foldl l acc (dispatchOne s)) c ≠ true := by
  induction l with
  | nil => exact fun acc _ h => ⟨h, ⟨fun _ h => h, fun _ h => h, rfl, fun _ => Iff.rfl⟩, by simp⟩
  | cons x l ih =>
    intro acc hm h
    have hx := hm x (by simp)
    have g1 := dispatchOne_grows s acc ((h.rows x).mpr (hl x hx))
    obtain ⟨h2, g2, served⟩ := ih (dispatchOne s acc x) (fun c hc => hm c (by simp [hc])) (h.one hx (hl x hx))
    refine ⟨h2, ⟨fun c hc => g2.holds c (g1.holds c hc), fun c hc => g2.calls c (g1.calls c hc),
      g2.scenario.trans g1.scenario, fun c => (g2.rows c).trans (g1.rows c)⟩, ?_⟩
    intro c hc hu hle hready
    rcases _root_.List.mem_cons.mp hc with rfl | hc
    · by_cases hs : hasSlot acc c = true
      · refine Or.inl (g2.holds c ?_)
        have : (isUnsettled (Map.get s.rows c) && decide ((Map.get s.rows c).lease = 0) && isReady s c && hasSlot acc c) = true := by
          simp only [Bool.and_eq_true, decide_eq_true_eq, isUnsettled_iff]; exact ⟨⟨⟨hu, hle⟩, hready⟩, hs⟩
        simp only [dispatchOne, this, ite_true, Holding, rowOf, mailboxProtocol.call, Map.get_put_self, LEASE_TICKS]
        simp
      · exact Or.inr (g2.hasSlot (g1.hasSlot hs))
    · exact served c hc hu hle hready

theorem dispatch_spec {s : State_} (hl : ∀ c ∈ s.mailbox, c ∈ s.rows) (on : s.online = true) :
    Dispatched s (dispatchReady s) ∧ Grows s (dispatchReady s) ∧
      ∀ c ∈ s.mailbox, Unsettled (rowOf s c) → (rowOf s c).lease = 0 → isReady s c = true →
        Holding (dispatchReady s) c ∨ hasSlot (dispatchReady s) c ≠ true := by
  rw [dispatchReady_eq on]
  exact fold_dispatch hl s.mailbox s (fun _ h => h) (Dispatched.refl s)

theorem dispatch_offline {s : State_} (off : s.online ≠ true) : dispatchReady s = s := by
  simp [dispatchReady, off]

/-- 排在最前、没有租约的那一条，只要有名额就一定得到派发。 -/
theorem dispatch_first {s : State_} (hl : ∀ c ∈ s.mailbox, c ∈ s.rows) (on : s.online = true) {c : String}
    {a b : _root_.List String} (hm : s.mailbox = a ++ c :: b) (ha : ∀ x ∈ a, ¬ Unsettled (rowOf s x))
    (hu : Unsettled (rowOf s c)) (hle : (rowOf s c).lease = 0) (hready : isReady s c = true)
    (hs : hasSlot s c = true) : (callOf (dispatchReady s) c).op ≠ "none" := by
  rw [dispatchReady_eq on, hm]
  have skip : ∀ l : _root_.List String, (∀ x ∈ l, ¬ Unsettled (rowOf s x)) →
      Quint.List.foldl l s (dispatchOne s) = s := by
    intro l; induction l with
    | nil => intro _; rfl
    | cons x l ih =>
      intro h
      have hx : isUnsettled (Map.get s.rows x) = false := by
        have := h x (by simp); rw [← isUnsettled_iff] at this; simpa using this
      have : dispatchOne s s x = s := by simp [dispatchOne, hx]
      rw [Quint.List.foldl_cons, this]; exact ih fun y hy => h y (by simp [hy])
  rw [Quint.List.foldl_append, skip a ha, Quint.List.foldl_cons]
  have hcm : c ∈ s.mailbox := by rw [hm]; simp
  have hit : (callOf (dispatchOne s s c) c).op ≠ "none" := by
    have : (isUnsettled (Map.get s.rows c) && decide ((Map.get s.rows c).lease = 0) && isReady s c && hasSlot s c) = true := by
      simp only [Bool.and_eq_true, decide_eq_true_eq, isUnsettled_iff]; exact ⟨⟨⟨hu, hle⟩, hready⟩, hs⟩
    simp only [dispatchOne, this, ite_true, callOf, mailboxProtocol.call, Map.get_put_self]
    split <;> decide
  exact (fold_dispatch hl b _ (fun x hx => by rw [hm]; simp [hx])
    ((Dispatched.refl s).one hcm (hl c hcm))).2.1.calls c hit

/-! ### 排队 -/

/-- 信箱、租约与在途请求之间的规律。 -/
structure Lined (s : State_) : Prop where
  once : s.mailbox.Nodup
  queued : ∀ c ∈ s.rows, (rowOf s c).status ≠ "absent" → c ∈ s.mailbox
  lease : ∀ c ∈ s.rows, 0 ≤ (rowOf s c).lease
  spare : ∀ c ∈ s.rows, 0 < (rowOf s c).lease → (callOf s c).op ≠ "none" ∨
    (rowOf s c).status = "unconfirmed" ∧ (rowOf s c).lease = 1
  held : ∀ c ∈ s.rows, (callOf s c).op ≠ "none" → (rowOf s c).status = "claimed" ∧ 1 < (rowOf s c).lease
  ops : ∀ c ∈ s.rows, (callOf s c).op = "none" ∨ (callOf s c).op = "consume" ∨ (callOf s c).op = "reconcile" ∧
    ((callOf s c).reply = "" ∨ (callOf s c).reply = "committed" ∨ (callOf s c).reply = "expired")
  offline : s.online ≠ true → ∀ c ∈ s.rows, (rowOf s c).lease = 0
  slots : ∀ lane, 0 ≤ slotsOf s lane → inFlight s lane ≤ slotsOf s lane

/-- 在线时，就绪而没有租约的指令，只会因为车道已满而等着。 -/
abbrev Front (s : State_) : Prop :=
  s.online = true → ∀ c ∈ s.rows, Unsettled (rowOf s c) → (rowOf s c).lease = 0 → isReady s c = true →
    hasSlot s c ≠ true

/-- 一步前后信箱的变化：次序不变，只会少几条，新来的排在最后；结清了的不会再变。 -/
structure Moves (s t : State_) : Prop where
  scenario : t.scenario = s.scenario
  rows : ∀ c, c ∈ t.rows ↔ c ∈ s.rows
  cut : ∃ l l', t.mailbox = l ++ l' ∧ _root_.List.Sublist l s.mailbox ∧ ∀ x ∈ l', x ∉ s.mailbox
  kept : ∀ c ∈ s.mailbox, Lasting (commandOf s c) → c ∈ t.mailbox
  rises : ∀ c ∈ s.mailbox, Unsettled (rowOf t c) → Unsettled (rowOf s c)
  settled : ∀ c ∈ s.mailbox, ¬ Unsettled (rowOf s c) → (rowOf t c).status = (rowOf s c).status
  rests : ∀ c ∈ s.mailbox, (callOf s c).op = "none" → (rowOf s c).lease = 0 →
    (callOf t c).op ≠ "none" ∨ (rowOf t c).lease = 0
  asks : ∀ c ∈ s.mailbox, (callOf s c).op = "none" → Lasting (commandOf s c) → (callOf t c).op ≠ "reconcile"

theorem isReady_iff (s : State_) (c : String) : isReady s c = true ↔
    ∀ p ∈ s.rows, Unsettled (rowOf s p) → (commandOf s p).conv = (commandOf s c).conv →
      mustWaitFor (commandOf s c) (commandOf s p) = true → isBefore s p c ≠ true := by
  simp only [isReady, Bool.not_eq_true', Set.exists]
  rw [← Bool.not_eq_true]
  simp only [_root_.List.any_eq_true, Set.mem_toList, Map.mem_keys, Bool.and_eq_true, decide_eq_true_eq, isUnsettled_iff]
  grind

theorem ready_back {s t : State_} {c : String} (hsc : t.scenario = s.scenario)
    (hu : ∀ p ∈ s.rows, Unsettled (rowOf s p) → p ∈ t.rows ∧ Unsettled (rowOf t p))
    (hb : ∀ p, isBefore s p c = true → isBefore t p c = true) (h : isReady t c = true) : isReady s c = true := by
  rw [isReady_iff] at h ⊢
  rw [commandOf_same hsc] at h
  exact fun p hp h1 h2 h3 h4 => h p (hu p hp h1).1 (hu p hp h1).2 h2 h3 (hb p h4)

/-- 派发保住排队的规律，并且派完之后没有该派而未派的。 -/
theorem Lined.dispatch {s : State_} (h : Lined s) (hl : ∀ c ∈ s.mailbox, c ∈ s.rows) :
    Lined (dispatchReady s) ∧ Front (dispatchReady s) := by
  by_cases on : s.online = true
  case neg => rw [dispatch_offline on]; exact ⟨h, fun h' => absurd h' on⟩
  obtain ⟨d, _, served⟩ := dispatch_spec hl on
  generalize dispatchReady s = t at d served
  have hr := d.rows
  have each := d.each
  obtain ⟨once, queued, lease, spare, held, ops, offline, slots⟩ := h
  refine ⟨⟨d.mailbox ▸ once, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩, ?_⟩
  · intro c hc; have := each c; have := queued c; rw [d.mailbox]; grind
  · intro c hc; have := each c; have := lease c; grind
  · intro c hc; have := each c; have := spare c; grind
  · intro c hc; have := each c; have := held c; grind
  · intro c hc; have := each c; have := ops c; grind
  · intro h; exact absurd (d.online ▸ on) h
  · intro lane h0
    have h1 : slotsOf t lane = slotsOf s lane := by simp only [slotsOf, d.scenario]
    rw [h1] at h0 ⊢
    exact d.slots lane (slots lane h0)
  · intro _ c hc hu h0 hready
    have hc' := (hr c).mp hc
    rcases each c with ⟨h1, h2⟩ | ⟨_, h1, _⟩
    · rw [h1] at hu h0
      have back : isReady s c = true := ready_back d.scenario
        (fun p hp hup => ⟨(hr p).mpr hp, by have := each p; grind⟩) (fun p hb => by rw [before_same d.mailbox]; exact hb) hready
      rcases served c (queued c hc' (by grind)) hu h0 back with h | h
      · have := h.2; rw [h1] at this; omega
      · exact h
    · rw [h1] at h0; simp at h0

theorem Moves.dispatch {s b : State_} (m : Moves s b) (hl : ∀ c ∈ b.mailbox, c ∈ b.rows) : Moves s (dispatchReady b) := by
  by_cases on : b.online = true
  case neg => rw [dispatch_offline on]; exact m
  obtain ⟨d, _, _⟩ := dispatch_spec hl on
  generalize dispatchReady b = t at d
  have each := d.each
  obtain ⟨hsc, hr, cut, kept, rises, settled, rests, asks⟩ := m
  refine ⟨d.scenario.trans hsc, fun c => (d.rows c).trans (hr c), d.mailbox ▸ cut, d.mailbox ▸ kept, ?_, ?_, ?_, ?_⟩
  · intro c hc; have := each c; have := rises c hc; grind
  · intro c hc; have := each c; have := settled c hc; have := rises c hc; grind
  · intro c hc; have := each c; have := rests c hc; grind
  · intro c hc h1 h2
    have h4 := each c; have h5 := asks c hc h1 h2
    have h3 : offlineAllowed (commandOf b c) = true := by rw [commandOf_same hsc]; exact (offlineAllowed_iff _).mpr h2
    rw [h3] at h4; grind

/-- 信箱、命令与宿主机一侧原样，只有几条指令的认领和在途请求变了。 -/
structure Quiet (s t : State_) : Prop where
  scenario : t.scenario = s.scenario
  mailbox : t.mailbox = s.mailbox
  online : t.online = s.online
  convs : t.convs = s.convs
  receipts : t.receipts = s.receipts
  stopped : t.stopped = s.stopped
  rows : ∀ c, c ∈ t.rows ↔ c ∈ s.rows
  late : ∀ m ∈ t.late, m ∈ s.late ∨
    m.cmd ∈ s.rows ∧ (callOf s m.cmd).op ≠ "none" ∧ m.op = (callOf s m.cmd).op ∧ m.overdue = (rowOf s m.cmd).overdue

theorem Quiet.refl (s : State_) : Quiet s s :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, fun _ => Iff.rfl, fun _ h => Or.inl h⟩

/-- 对名单里的指令各处理一次，互不影响。 -/
theorem fold_touch {s : State_} {f : State_ → String → State_} {P : String → Row → Call → Prop}
    (l : _root_.List String) : ∀ acc, l.Nodup → Quiet s acc →
    (∀ c ∈ l, rowOf acc c = rowOf s c ∧ callOf acc c = callOf s c) →
    (∀ acc, ∀ c ∈ l, rowOf acc c = rowOf s c → callOf acc c = callOf s c → Quiet s acc →
      Quiet s (f acc c) ∧ P c (rowOf (f acc c) c) (callOf (f acc c) c) ∧
      ∀ d, d ≠ c → rowOf (f acc c) d = rowOf acc d ∧ callOf (f acc c) d = callOf acc d) →
    Quiet s (Quint.List.foldl l acc f) ∧ ∀ c,
      (c ∈ l → P c (rowOf (Quint.List.foldl l acc f) c) (callOf (Quint.List.foldl l acc f) c)) ∧
      (c ∉ l → rowOf (Quint.List.foldl l acc f) c = rowOf acc c ∧ callOf (Quint.List.foldl l acc f) c = callOf acc c) := by
  induction l with
  | nil => exact fun acc _ h _ _ => ⟨h, by simp⟩
  | cons x l ih =>
    intro acc nd q same hf
    obtain ⟨q', hx, rest⟩ := hf acc x (by simp) (same x (by simp)).1 (same x (by simp)).2 q
    have hn := _root_.List.nodup_cons.mp nd
    obtain ⟨h1, h2⟩ := ih (f acc x) hn.2 q' (fun c hc => by
      have hcx : c ≠ x := fun h => hn.1 (h ▸ hc)
      rw [(rest c hcx).1, (rest c hcx).2]; exact same c (by simp [hc])) (fun acc c hc => hf acc c (by simp [hc]))
    refine ⟨h1, fun c => ⟨fun hc => ?_, fun hc => ?_⟩⟩
    · by_cases hcl : c ∈ l
      · exact (h2 c).1 hcl
      · have hcx : c = x := by simpa [hcl] using hc
        subst hcx
        have := (h2 c).2 hcl
        show P c (rowOf (Quint.List.foldl l (f acc c) f) c) (callOf (Quint.List.foldl l (f acc c) f) c)
        rw [this.1, this.2]; exact hx
    · simp only [_root_.List.mem_cons, not_or] at hc
      have h3 := (h2 c).2 hc.2
      have h4 := rest c hc.1
      exact ⟨h3.1.trans h4.1, h3.2.trans h4.2⟩

theorem quiet_abandon {s acc : State_} (q : Quiet s acc) {c : String} (hc : c ∈ s.rows)
    (hr : rowOf acc c = rowOf s c) (hk : callOf acc c = callOf s c) : Quiet s (mailboxProtocol.abandon acc c) := by
  refine ⟨q.scenario, q.mailbox, q.online, q.convs, q.receipts, q.stopped, q.rows, ?_⟩
  intro m hm
  have := q.late m
  simp only [mailboxProtocol.abandon] at hm
  split at hm
  · rename_i h
    simp only [Bool.and_eq_true, decide_eq_true_eq] at h
    have : m ∈ acc.late ∨ m = { cmd := c, op := (callOf acc c).op, overdue := (rowOf acc c).overdue } := by simpa using hm
    rcases this with h' | rfl
    · exact q.late m h'
    · refine Or.inr ⟨hc, ?_, ?_, ?_⟩
      · have := h.1.1; rw [← hk]; exact this
      · rw [hk]
      · rw [hr]
  · exact q.late m hm

theorem calls_nodup {s : State_} (h : Lined s) : (callsInOrder s).Nodup := by
  unfold callsInOrder List.select; exact h.once.filter _

/-- 连接断开之后：在途的都成了结果未知，租约归零。 -/
structure Lost (s t : State_) : Prop where
  scenario : t.scenario = s.scenario
  mailbox : t.mailbox = s.mailbox
  convs : t.convs = s.convs
  receipts : t.receipts = s.receipts
  stopped : t.stopped = s.stopped
  rows : ∀ c, c ∈ t.rows ↔ c ∈ s.rows
  late : ∀ m ∈ t.late, m ∈ s.late ∨
    m.cmd ∈ s.rows ∧ (callOf s m.cmd).op ≠ "none" ∧ m.op = (callOf s m.cmd).op ∧ m.overdue = (rowOf s m.cmd).overdue
  each : ∀ c ∈ s.rows, (rowOf t c).lease = 0 ∧ (rowOf t c).overdue = (rowOf s c).overdue ∧ (callOf t c).op = "none" ∧
    ((rowOf t c).status = (rowOf s c).status ∨ (callOf s c).op ≠ "none" ∧ (rowOf t c).status = "unconfirmed")

theorem lost_of_fold {s : State_} (inv : Inv s) (h : Lined s) {f : State_ → String → State_}
    (hf : ∀ acc c, f acc c = markUnconfirmed (mailboxProtocol.abandon acc c) c ∨ f acc c = mailboxProtocol.abandon acc c) :
    Lost s (goOffline (Quint.List.foldl (callsInOrder s) s f)) := by
  obtain ⟨q, each⟩ := fold_touch (s := s) (f := f)
    (P := fun c row call => row.overdue = (rowOf s c).overdue ∧ call.op = "none" ∧
      (row.status = (rowOf s c).status ∨ row.status = "unconfirmed")) (callsInOrder s) s (calls_nodup h) (Quiet.refl s)
    (fun _ _ => ⟨rfl, rfl⟩) (fun acc c hc hr hk q => by
      have left := quiet_abandon q (inv.ledger.listed c ((mem_callsInOrder s c).mp hc).1).1 hr hk
      rcases hf acc c with h | h <;> rw [h]
      · refine ⟨⟨left.scenario, left.mailbox, left.online, left.convs, left.receipts, left.stopped, ?_, left.late⟩, ?_, ?_⟩
        · intro d; have := left.rows d; simp only [markUnconfirmed, mailboxProtocol.abandon] at this ⊢
          have hc := (inv.ledger.listed c ((mem_callsInOrder s c).mp hc).1).1
          have := q.rows c; grind
        · simp only [markUnconfirmed, mailboxProtocol.abandon, rowOf, callOf, Map.get_put_self, Map.get_setBy_self, NO_CALL] at hr ⊢
          rw [hr]; simp
        · intro d hd
          simp only [markUnconfirmed, mailboxProtocol.abandon, rowOf, callOf]
          exact ⟨Map.get_setBy_of_ne _ hd.symm, Map.get_put_of_ne _ hd.symm⟩
      · refine ⟨left, ?_, ?_⟩
        · simp only [mailboxProtocol.abandon, rowOf, callOf, Map.get_put_self, NO_CALL] at hr ⊢
          rw [hr]; simp
        · intro d hd
          simp only [mailboxProtocol.abandon, rowOf, callOf]
          exact ⟨trivial, Map.get_put_of_ne _ hd.symm⟩)
  generalize Quint.List.foldl (callsInOrder s) s f = u at q each
  refine ⟨q.scenario, q.mailbox, q.convs, q.receipts, q.stopped, by simp [goOffline, q.rows], q.late, ?_⟩
  intro c hc
  have hrow : rowOf (goOffline u) c = { rowOf u c with lease := 0 } := by
    simp only [rowOf, goOffline]; exact Map.get_mapBy _ (by simpa using (q.rows c).mpr hc)
  have hcall : callOf (goOffline u) c = callOf u c := rfl
  rw [hrow, hcall]
  have mem := mem_callsInOrder s c
  have e := each c
  have cl := inv.ledger.calling c hc
  have hq := h.queued c hc
  by_cases hm : c ∈ callsInOrder s
  · have e := e.1 hm
    have := mem.mp hm
    exact ⟨rfl, e.1, e.2.1, e.2.2.imp id fun h => ⟨this.2, h⟩⟩
  · have e := e.2 hm
    rw [e.1, e.2]
    refine ⟨rfl, rfl, Classical.byContradiction fun hop => hm (mem.mpr ⟨hq ?_, hop⟩), Or.inl rfl⟩
    rw [cl hop]; decide

theorem Inv.lost {s : State_} (inv : Inv s) (h : Lined s) : Lost s (loseConnection s) :=
  lost_of_fold inv h fun _ _ => Or.inl rfl

/-- 一个名额也没人占。 -/
theorem inFlight_zero {t : State_} (h : ∀ c ∈ t.rows, (rowOf t c).lease = 0) (lane : Bool) : inFlight t lane ≤ 0 := by
  refine Classical.byContradiction fun hn => ?_
  obtain ⟨c, hc⟩ := exists_holder (s := t) (lane := lane) (by omega)
  have := (mem_holders t lane c).mp hc
  have := h c this.1
  have h2 := ‹c ∈ t.rows ∧ Holding t c ∧ _›.2.1.2
  omega

theorem Lost.lined {s t : State_} (l : Lost s t) (h : Lined s) (inv : Inv s) : Lined t := by
  obtain ⟨hsc, hm, _, _, _, hr, _, each⟩ := l
  refine ⟨hm ▸ h.once, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro c hc hu
    have hc := (hr c).mp hc
    have := each c hc; have := h.queued c hc; have := inv.ledger.calling c hc
    rw [hm]; grind
  · intro c hc; have := each c ((hr c).mp hc); omega
  · intro c hc; have := each c ((hr c).mp hc); omega
  · intro c hc hop; exact absurd (each c ((hr c).mp hc)).2.2.1 hop
  · intro c hc; exact Or.inl (each c ((hr c).mp hc)).2.2.1
  · intro _ c hc; exact (each c ((hr c).mp hc)).1
  · intro lane h0
    have := inFlight_zero (t := t) (fun c hc => (each c ((hr c).mp hc)).1) lane
    omega

theorem Lost.moves {s t : State_} (l : Lost s t) (inv : Inv s) : Moves s t := by
  obtain ⟨hsc, hm, _, _, _, hr, _, each⟩ := l
  have hl := inv.ledger.listed
  refine ⟨hsc, hr, ⟨s.mailbox, [], by simp [hm], _root_.List.Sublist.refl _, by simp⟩, fun c hc _ => hm ▸ hc, ?_, ?_, ?_, ?_⟩
  · intro c hc; have := each c (hl c hc).1; have := inv.ledger.calling c (hl c hc).1; grind
  · intro c hc; have := each c (hl c hc).1; have := inv.ledger.calling c (hl c hc).1; grind
  · intro c hc _ _; exact Or.inr (each c (hl c hc).1).1
  · intro c hc _ _; rw [(each c (hl c hc).1).2.2.1]; decide

/-- 一步之后，排队的规律仍在，信箱只按规矩变化。 -/
structure Advances (s t : State_) : Prop where
  lined : Lined t
  front : Front t
  moves : Moves s t

theorem Advances.dispatch {s b : State_} (h : Lined b) (m : Moves s b) (hl : ∀ c ∈ b.mailbox, c ∈ b.rows) :
    Advances s (dispatchReady b) :=
  ⟨(h.dispatch hl).1, (h.dispatch hl).2, m.dispatch hl⟩

/-- 占着的名额没有变多，上限就仍然守住。 -/
theorem slots_mono {s t : State_} (h : Lined s) (hsc : t.scenario = s.scenario)
    (hh : ∀ c ∈ t.rows, Holding t c → c ∈ s.rows ∧ Holding s c) (lane : Bool) (h0 : 0 ≤ slotsOf t lane) :
    inFlight t lane ≤ slotsOf t lane := by
  have h1 : slotsOf t lane = slotsOf s lane := by simp only [slotsOf, hsc]
  have := inFlight_mono (s := t) (t := s) lane (by
    intro c; simp only [mem_holders, laneOf, commandOf_same hsc]; have := hh c; grind)
  have := h.slots lane (h1 ▸ h0)
  omega

/-- 名额没有变少的话，原来派不出去的仍然派不出去。 -/
theorem full_mono {s t : State_} (hsc : t.scenario = s.scenario)
    (hh : ∀ c ∈ s.rows, Holding s c → c ∈ t.rows ∧ Holding t c) {c : String} (h : hasSlot s c ≠ true) :
    hasSlot t c ≠ true := by
  rw [Ne, hasSlot_iff] at h ⊢
  have hcmd := commandOf_same hsc
  have := inFlight_mono (s := s) (t := t) (laneOf s c) (by
    intro x; simp only [mem_holders, laneOf, hcmd]; have := hh x; grind)
  simp only [laneOf, slotsOf, hcmd, hsc] at *
  omega

theorem Lined.conclude {s t : State_} (h : Lined s) (inv : Inv s) {c status : String} (hc : c ∈ s.rows)
    (hu : Unsettled (rowOf s c)) (hs : ¬ Unsettled { NO_ROW with status := status })
    (ht : t = { s with rows := Map.put s.rows c { NO_ROW with status := status }, calls := Map.put s.calls c NO_CALL }) :
    Lined t ∧ Moves s t := by
  have hrow : ∀ d, rowOf t d = if c = d then { NO_ROW with status := status } else rowOf s d := by
    intro d; subst ht; exact Map.get_put _ _ _ _
  have hcall : ∀ d, callOf t d = if c = d then NO_CALL else callOf s d := by
    intro d; subst ht; exact Map.get_put _ _ _ _
  have hr : ∀ d, d ∈ t.rows ↔ d ∈ s.rows := by subst ht; simp only; grind
  have hsc : t.scenario = s.scenario := by subst ht; rfl
  have hm : t.mailbox = s.mailbox := by subst ht; rfl
  have ho : t.online = s.online := by subst ht; rfl
  clear ht
  have hsl := slots_mono (t := t) h hsc (by intro d hd; have := hr d; have := hrow d; grind [NO_ROW])
  obtain ⟨once, queued, lease, spare, held, ops, offline, slots⟩ := h
  refine ⟨⟨hm ▸ once, ?_, ?_, ?_, ?_, ?_, ?_, hsl⟩,
    ⟨hsc, hr, ⟨s.mailbox, [], by simp [hm], _root_.List.Sublist.refl _, by simp⟩, fun d hd _ => hm ▸ hd, ?_, ?_, ?_, ?_⟩⟩
  · intro d hd; have := queued d; rw [hm]; grind
  · intro d hd; have := lease d; grind [NO_ROW]
  · intro d hd; have := spare d; grind [NO_ROW, NO_CALL]
  · intro d hd; have := held d; simp only [hrow, hcall] at this ⊢; grind [NO_CALL]
  · intro d hd; have := ops d; grind [NO_CALL]
  · intro h d hd; have := offline (ho ▸ h) d; grind [NO_ROW]
  · intro d hd; grind
  · intro d hd; grind
  · intro d hd; grind [NO_ROW]
  · intro d hd; grind [NO_CALL]

theorem Lined.drop {s t : State_} (h : Lined s) {c : String} (hc : c ∈ s.rows) (hk : ¬ Lasting (commandOf s c))
    (hu : Unsettled (rowOf s c))
    (ht : t = { s with
      mailbox := Quint.List.select s.mailbox fun x => decide (x ≠ c)
      rows := Map.put s.rows c NO_ROW, calls := Map.put s.calls c NO_CALL }) : Lined t ∧ Moves s t := by
  have hrow : ∀ d, rowOf t d = if c = d then NO_ROW else rowOf s d := by
    intro d; subst ht; exact Map.get_put _ _ _ _
  have hcall : ∀ d, callOf t d = if c = d then NO_CALL else callOf s d := by
    intro d; subst ht; exact Map.get_put _ _ _ _
  have hr : ∀ d, d ∈ t.rows ↔ d ∈ s.rows := by subst ht; simp only; grind
  have hsc : t.scenario = s.scenario := by subst ht; rfl
  have hm : t.mailbox = s.mailbox.filter fun x => decide (x ≠ c) := by subst ht; rfl
  have hmem : ∀ d, d ∈ t.mailbox ↔ d ∈ s.mailbox ∧ d ≠ c := by rw [hm]; simp
  have ho : t.online = s.online := by subst ht; rfl
  clear ht
  have hsl := slots_mono (t := t) h hsc (by intro d hd; have := hr d; have := hrow d; grind [NO_ROW])
  obtain ⟨once, queued, lease, spare, held, ops, offline, slots⟩ := h
  refine ⟨⟨hm ▸ once.filter _, ?_, ?_, ?_, ?_, ?_, ?_, hsl⟩,
    ⟨hsc, hr, ⟨t.mailbox, [], by simp, hm ▸ _root_.List.filter_sublist, by simp⟩, ?_, ?_, ?_, ?_, ?_⟩⟩
  · intro d hd; have := queued d; rw [hmem]; grind [NO_ROW]
  · intro d hd; have := lease d; grind [NO_ROW]
  · intro d hd; have := spare d; grind [NO_ROW, NO_CALL]
  · intro d hd; have := held d; simp only [hrow, hcall] at this ⊢; grind [NO_CALL]
  · intro d hd; have := ops d; grind [NO_CALL]
  · intro h d hd; have := offline (ho ▸ h) d; grind [NO_ROW]
  · intro d hd hl; rw [hmem]; exact ⟨hd, fun h => hk (h ▸ hl)⟩
  · intro d hd; grind [NO_ROW]
  · intro d hd; grind
  · intro d hd; grind [NO_ROW]
  · intro d hd; grind [NO_CALL]

/-- 请求曾被封口，改用对账再问一次；名额不让出。 -/
theorem Advances.reconcile {s : State_} (h : Lined s) (f : Front s) {c : String} (hc : c ∈ s.rows)
    (hop : (callOf s c).op ≠ "none") (waiting : Bool) : Advances s (mailboxProtocol.call s c "reconcile" waiting) := by
  generalize ht : mailboxProtocol.call s c "reconcile" waiting = t
  have hrow : ∀ d, rowOf t d = if c = d then { rowOf s c with status := "claimed", lease := 3 } else rowOf s d := by
    intro d; subst ht; exact Map.get_put _ _ _ _
  have hcall : ∀ d, callOf t d = if c = d then { op := "reconcile", waiting := waiting, reply := "" } else callOf s d := by
    intro d; subst ht; exact Map.get_put _ _ _ _
  have hr : ∀ d, d ∈ t.rows ↔ d ∈ s.rows := by subst ht; simp only [mailboxProtocol.call]; grind
  have hsc : t.scenario = s.scenario := by subst ht; rfl
  have hm : t.mailbox = s.mailbox := by subst ht; rfl
  have ho : t.online = s.online := by subst ht; rfl
  clear ht
  have hh : Holding s c := ⟨(h.held c hc hop).1, by have := (h.held c hc hop).2; omega⟩
  have holds : ∀ d, Holding t d ↔ Holding s d := by intro d; simp only [Holding, hrow]; grind
  have hsl := slots_mono (t := t) h hsc (fun d hd hx => ⟨(hr d).mp hd, (holds d).mp hx⟩)
  obtain ⟨once, queued, lease, spare, held, ops, offline, slots⟩ := h
  refine ⟨⟨hm ▸ once, ?_, ?_, ?_, ?_, ?_, ?_, hsl⟩, ?_,
    ⟨hsc, hr, ⟨s.mailbox, [], by simp [hm], _root_.List.Sublist.refl _, by simp⟩, fun d hd _ => hm ▸ hd, ?_, ?_, ?_, ?_⟩⟩
  · intro d hd; have := queued d; rw [hm]; grind
  · intro d hd; have := lease d; grind
  · intro d hd; have := spare d; grind
  · intro d hd; have := held d; grind
  · intro d hd; have := ops d; grind
  · intro h; have := offline (ho ▸ h) c hc; omega
  · intro on d hd hu h0 hready
    have hd' := (hr d).mp hd
    have hcd : c ≠ d := by rintro rfl; rw [hrow] at h0; simp at h0
    have hrd := hrow d
    rw [ite_eq_right hcd] at hrd
    refine full_mono hsc (fun x hx hh => ⟨(hr x).mpr hx, (holds x).mpr hh⟩)
      (f (ho ▸ on) d hd' (hrd ▸ hu) (hrd ▸ h0) (ready_back hsc ?_ (fun p hb => by rw [before_same hm]; exact hb) hready))
    intro p hp hup; refine ⟨(hr p).mpr hp, ?_⟩; have := hrow p; grind
  · intro d hd; grind
  · intro d hd; grind
  · intro d hd; grind
  · intro d hd; grind

theorem before_grow {s t : State_} {x p c : String} (h : t.mailbox = s.mailbox ++ [x])
    (hb : isBefore s p c = true) : isBefore t p c = true := by
  simp only [isBefore_iff, h] at *
  obtain ⟨a, b, hab, hp, hc⟩ := hb
  exact ⟨a, b ++ [x], by simp [hab], hp, by simp [hc]⟩

/-- 登记一条新的：认领了就占一个名额，没认领就是车道已满或者还要等前面的。 -/
theorem Advances.register {s t : State_} (h : Lined s) (f : Front s) (inv : Inv s) {c : String} {row : Row} {call : Call}
    (hc : c ∈ s.rows) (ha : (rowOf s c).status = "absent")
    (hr : row.status = "claimed" ∧ row.lease = 3 ∧ call.op = "consume" ∧ call.reply = "" ∧ s.online = true ∧
        hasSlot s c = true ∨
      row.status = "pending" ∧ row.lease = 0 ∧ call = callOf s c ∧
        (s.online = true → isReady { s with mailbox := s.mailbox ++ [c] } c = true → hasSlot s c ≠ true))
    (ht : t = { s with mailbox := s.mailbox ++ [c], rows := Map.put s.rows c row, calls := Map.put s.calls c call }) :
    Advances s t := by
  have hrow : ∀ d, rowOf t d = if c = d then row else rowOf s d := by
    intro d; subst ht; exact Map.get_put _ _ _ _
  have hcall : ∀ d, callOf t d = if c = d then call else callOf s d := by
    intro d; subst ht; exact Map.get_put _ _ _ _
  have hrs : ∀ d, d ∈ t.rows ↔ d ∈ s.rows := by subst ht; simp only; grind
  have hsc : t.scenario = s.scenario := by subst ht; rfl
  have hm : t.mailbox = s.mailbox ++ [c] := by subst ht; rfl
  have ho : t.online = s.online := by subst ht; rfl
  clear ht
  have hcm : c ∉ s.mailbox := fun h => (inv.ledger.listed c h).2 ha
  have hcop : (callOf s c).op = "none" := Classical.byContradiction fun h => by
    have := inv.ledger.calling c hc h; rw [this] at ha; simp at ha
  have hsl : ∀ lane, 0 ≤ slotsOf t lane → inFlight t lane ≤ slotsOf t lane := by
    rcases hr with hr | hr
    · intro lane h0
      have h1 : slotsOf t lane = slotsOf s lane := by simp only [slotsOf, hsc]
      rw [h1] at h0 ⊢
      have old := h.slots lane h0
      have member : ∀ x, x ∈ holders t lane → x ∈ holders s lane ∨ x = c ∧ laneOf s c = lane := by
        intro x; simp only [mem_holders, laneOf, Holding, commandOf_same hsc, hrow, hrs]; grind
      have hslot := (hasSlot_iff s c).mp hr.2.2.2.2.2
      by_cases hlc : laneOf s c = lane
      · have := inFlight_add (lane := lane) (c := c) (fun x hx => (member x hx).imp id And.left)
        subst hlc; omega
      · have := inFlight_mono (lane := lane) (fun x hx => (member x hx).resolve_right fun h => hlc h.2)
        omega
    · exact slots_mono h hsc (by intro d hd; have := hrs d; simp only [Holding, hrow]; grind)
  have more : ∀ x ∈ s.rows, Holding s x → x ∈ t.rows ∧ Holding t x := by
    intro x hx hh; refine ⟨(hrs x).mpr hx, ?_⟩; simp only [Holding, hrow] at *; grind
  obtain ⟨once, queued, lease, spare, held, ops, offline, slots⟩ := h
  refine ⟨⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, hsl⟩, ?_,
    ⟨hsc, hrs, ⟨s.mailbox, [c], hm, _root_.List.Sublist.refl _, by simpa using hcm⟩, fun d hd _ => by rw [hm]; simp [hd],
      ?_, ?_, ?_, ?_⟩⟩
  · rw [hm, _root_.List.nodup_append]; refine ⟨once, by simp, ?_⟩; intro a ha b hb; simp at hb; grind
  · intro d hd; have := queued d; rw [hm]; grind
  · intro d hd; have := lease d; grind
  · intro d hd; have := spare d; grind
  · intro d hd; have := held d; simp only [hrow, hcall] at this ⊢; grind
  · intro d hd
    have := ops d ((hrs d).mp hd)
    rw [hcall]
    by_cases hcd : c = d
    · rw [ite_eq_left hcd]; clear this; grind
    · rw [ite_eq_right hcd]; exact this
  · intro h d hd; have := offline (ho ▸ h) d; grind
  · intro on d hd hu h0 hready
    have hd' := (hrs d).mp hd
    have unsettled : ∀ p ∈ s.rows, Unsettled (rowOf s p) → p ∈ t.rows ∧ Unsettled (rowOf t p) := by
      intro p hp hup; refine ⟨(hrs p).mpr hp, ?_⟩; have := hrow p; grind
    by_cases hcd : c = d
    · subst hcd
      have hrc := hrow c
      rw [ite_eq_left rfl] at hrc
      rcases hr with hr | hr
      · rw [hrc] at h0; omega
      · refine full_mono hsc more (hr.2.2.2 (ho ▸ on) ?_)
        exact ready_back (s := { s with mailbox := s.mailbox ++ [c] }) hsc unsettled
          (fun p hb => by rw [before_same (s := { s with mailbox := s.mailbox ++ [c] }) hm]; exact hb) hready
    · have hrd := hrow d
      rw [ite_eq_right hcd] at hrd
      exact full_mono hsc more (f (ho ▸ on) d hd' (hrd ▸ hu) (hrd ▸ h0)
        (ready_back hsc unsettled (fun p hb => before_grow hm hb) hready))
  · intro d hd; grind
  · intro d hd; grind
  · intro d hd; grind
  · intro d hd; grind

theorem Advances.submit {s : State_} (h : Lined s) (f : Front s) (inv : Inv s) {c : String} (hc : c ∈ s.rows)
    (ha : (rowOf s c).status = "absent") : Advances s (mailboxProtocol.submit s c) := by
  have hcop : callOf s c = { callOf s c with op := (callOf s c).op } := rfl
  unfold mailboxProtocol.submit
  dsimp only
  split
  case isTrue hh =>
    simp only [Bool.and_eq_true] at hh
    exact Advances.register h f inv (row := { rowOf s c with status := "claimed", lease := 3 })
      (call := { op := "consume", waiting := true, reply := "" }) hc ha
      (Or.inl ⟨rfl, rfl, rfl, rfl, hh.1.1, hh.2⟩) (by simp only [mailboxProtocol.call, LEASE_TICKS])
  case isFalse hn =>
    split
    case isTrue hl =>
      have put_same : Map.put s.calls c (callOf s c) = s.calls := by
        have hmem := (inv.ledger.calls c).mpr hc
        apply Std.ExtTreeMap.ext_getElem?
        intro j
        simp only [Map.put, Std.ExtTreeMap.getElem?_insert, Std.LawfulEqCmp.compare_eq_iff_eq]
        split
        · rename_i h; subst h
          rw [Std.ExtTreeMap.getElem?_eq_some_getElem hmem]
          simp only [callOf, Map.get, Std.ExtTreeMap.getD_eq_getD_getElem?, Std.ExtTreeMap.getElem?_eq_some_getElem hmem, Option.getD_some]
        · rfl
      refine Advances.register h f inv (row := { NO_ROW with status := "pending" }) (call := callOf s c) hc ha
        (Or.inr ⟨rfl, rfl, rfl, fun on hready hs => hn ?_⟩) (by rw [put_same])
      simp only [Bool.and_eq_true]; exact ⟨⟨on, hready⟩, hs⟩
    case isFalse =>
      exact ⟨h, f, ⟨rfl, fun _ => Iff.rfl, ⟨s.mailbox, [], by simp, _root_.List.Sublist.refl _, by simp⟩, fun _ h _ => h,
        fun _ _ h => h, fun _ _ _ => rfl, fun _ _ _ h => Or.inr h, fun _ _ h _ => by rw [h]; decide⟩⟩

/-! ### 每一步都守规矩 -/

/-- 有一份请求会让宿主机给 `c` 封口：对账、逾期，或者会话不存在。 -/
abbrev Closable (s : State_) (c : String) : Prop :=
  (callOf s c).op ≠ "none" ∧ (callOf s c).op ≠ "consume" ∨ (rowOf s c).overdue = true ∨
  (commandOf s c).conv ∉ s.convs ∨ ∃ m ∈ s.late, m.cmd = c ∧ (m.op ≠ "consume" ∨ m.overdue = true)

/-- 一步前后宿主机听到的与记下的。 -/
structure Hears (s t : State_) : Prop where
  convs : ∀ v ∈ s.convs, v ∈ t.convs
  stopped : ∀ r ∈ s.stopped, r ∈ t.stopped
  late : ∀ m ∈ t.late, m ∈ s.late ∨
    m.cmd ∈ s.rows ∧ (callOf s m.cmd).op ≠ "none" ∧ m.op = (callOf s m.cmd).op ∧ m.overdue = (rowOf s m.cmd).overdue
  overdue : s.online = true → ∀ c ∈ s.mailbox, Unsettled (rowOf t c) → (rowOf t c).overdue = (rowOf s c).overdue
  closes : ∀ c ∈ s.rows, receiptOf t c = "closed" → receiptOf s c = "closed" ∨ Closable s c
  commits : ∀ c ∈ s.rows, (commandOf s c).kind = "stop" → receiptOf t c = "committed" →
    receiptOf s c = "committed" ∨ (stopCovers s c = true → (commandOf s c).task ∈ t.stopped)
  unheard : ∀ c, ¬ Requested s c → receiptOf t c = receiptOf s c

theorem Hears.dispatch {s b : State_} (h : Hears s b) (hl : ∀ c ∈ b.mailbox, c ∈ b.rows) : Hears s (dispatchReady b) := by
  by_cases on : b.online = true
  case neg => rw [dispatch_offline on]; exact h
  obtain ⟨d, _, _⟩ := dispatch_spec hl on
  generalize dispatchReady b = t at d
  obtain ⟨h1, h2, h3, h4, h5, h6, h7⟩ := h
  refine ⟨d.convs ▸ h1, d.stopped ▸ h2, d.late ▸ h3, ?_, ?_, ?_, ?_⟩
  · intro on c hc; have := d.each c; have := h4 on c hc; grind
  · simp only [receiptOf, d.receipts]; exact h5
  · simp only [receiptOf, d.receipts, d.stopped]; exact h6
  · simp only [receiptOf, d.receipts]; exact h7

/-- 宿主机什么也没听到。 -/
theorem Hears.deaf {s t : State_} (h1 : t.convs = s.convs) (h2 : t.stopped = s.stopped) (h3 : t.receipts = s.receipts)
    (h4 : ∀ m ∈ t.late, m ∈ s.late ∨
      m.cmd ∈ s.rows ∧ (callOf s m.cmd).op ≠ "none" ∧ m.op = (callOf s m.cmd).op ∧ m.overdue = (rowOf s m.cmd).overdue)
    (h5 : s.online = true → ∀ c ∈ s.mailbox, Unsettled (rowOf t c) → (rowOf t c).overdue = (rowOf s c).overdue) :
    Hears s t :=
  ⟨by simp [h1], by simp [h2], h4, h5, fun c _ h => Or.inl (by simpa only [receiptOf, h3] using h),
    fun c _ _ h => Or.inl (by simpa only [receiptOf, h3] using h), fun c _ => by simp only [receiptOf, h3]⟩

structure Goes (s t : State_) : Prop where
  advances : Advances s t
  hears : Hears s t

theorem Goes.conclude {s t : State_} (h : Lined s) (inv : Inv s) {c status : String} (hc : c ∈ s.rows)
    (hu : Unsettled (rowOf s c)) (hs : ¬ Unsettled { NO_ROW with status := status })
    (ht : t = dispatchReady { s with rows := Map.put s.rows c { NO_ROW with status := status }, calls := Map.put s.calls c NO_CALL }) :
    Goes s t := by
  obtain ⟨h1, h2⟩ := h.conclude inv hc hu hs rfl
  have hl : ∀ d ∈ s.mailbox, d ∈ (Map.put s.rows c { NO_ROW with status := status }) :=
    fun d hd => (Map.mem_put _ _ _ _).mpr (Or.inr (inv.ledger.listed d hd).1)
  subst ht
  refine ⟨.dispatch h1 h2 hl, .dispatch (.deaf rfl rfl rfl (fun m hm => Or.inl hm) ?_) hl⟩
  intro _ d _ hd; simp only [rowOf] at *; grind

theorem Goes.drop {s t : State_} (h : Lined s) (inv : Inv s) {c : String} (hc : c ∈ s.rows)
    (hk : ¬ Lasting (commandOf s c)) (hu : Unsettled (rowOf s c)) (ht : t = forget s c) : Goes s t := by
  obtain ⟨h1, h2⟩ := h.drop hc hk hu rfl
  have hl : ∀ d ∈ Quint.List.select s.mailbox fun x => decide (x ≠ c), d ∈ (Map.put s.rows c NO_ROW) := by
    intro d hd; exact (Map.mem_put _ _ _ _).mpr (Or.inr (inv.ledger.listed d ((List.mem_select _ _ _).mp hd).1).1)
  subst ht
  refine ⟨.dispatch h1 h2 hl, .dispatch (.deaf rfl rfl rfl (fun m hm => Or.inl hm) ?_) hl⟩
  intro _ d _ hd; simp only [rowOf] at *; grind [NO_ROW]

theorem Goes.receive {s : State_} (h : Lined s) (f : Front s) (inv : Inv s) {c : String} (hc : c ∈ s.rows)
    (hr : (callOf s c).reply ≠ "") : Goes s (receiveReply s c) := by
  have hop : (callOf s c).op ≠ "none" := fun h => hr (inv.ledger.silent c hc h)
  have hu : Unsettled (rowOf s c) := Or.inr (Or.inl (inv.ledger.calling c hc hop))
  have reply := inv.ledger.reply c hc
  unfold receiveReply
  dsimp only
  split
  · exact .conclude h inv hc hu (by simp) rfl
  split
  · exact .conclude h inv hc hu (by simp) rfl
  split
  · split
    · exact .conclude h inv hc hu (by simp) rfl
    · exact .drop h inv hc (by grind) hu rfl
  split
  · refine ⟨.reconcile h f hc hop _, .deaf rfl rfl rfl (fun m hm => Or.inl hm) ?_⟩
    intro _ d _ hd; simp only [rowOf, mailboxProtocol.call] at *; grind
  · exact .drop h inv hc (by grind) hu rfl

theorem Lost.goes {s t : State_} (l : Lost s t) (off : t.online ≠ true) (h : Lined s) (inv : Inv s) : Goes s t :=
  ⟨⟨l.lined h inv, fun on => absurd on off, l.moves inv⟩, .deaf l.convs l.stopped l.receipts l.late
    fun _ c hc _ => (l.each c (inv.ledger.listed c hc).1).2.1⟩

theorem Goes.connect {s : State_} (h : Lined s) (inv : Inv s) : Goes s (connect s) := by
  have l := inv.lost h
  have l : Lost s { loseConnection s with online := true } := ⟨l.1, l.2, l.3, l.4, l.5, l.6, l.7, l.8⟩
  have hl : ∀ d ∈ ({ loseConnection s with online := true } : State_).mailbox,
      d ∈ ({ loseConnection s with online := true } : State_).rows := by
    rw [l.mailbox]; exact fun d hd => (l.rows d).mpr (inv.ledger.listed d hd).1
  exact ⟨.dispatch (l.lined h inv) (l.moves inv) hl, .dispatch (.deaf l.convs l.stopped l.receipts l.late
    fun _ c hc _ => (l.each c (inv.ledger.listed c hc).1).2.1) hl⟩

/-- 时钟走一拍。没有在途请求的，这一拍之后要么发出去了，要么租约已经归零。 -/
theorem Goes.tick {s : State_} (h : Lined s) (inv : Inv s) : Goes s (tick s) ∧
    ∀ c ∈ s.rows, (callOf s c).op = "none" → (callOf (tick s) c).op ≠ "none" ∨ (rowOf (tick s) c).lease = 0 := by
  unfold mailboxProtocol.tick
  generalize hag : ({ s with rows := _ } : State_) = aged
  have hrow : ∀ c ∈ s.rows, rowOf aged c = { rowOf s c with lease := if (rowOf s c).lease > 0 then (rowOf s c).lease - 1 else 0 } := by
    intro c hc; subst hag; simp only [rowOf]; rw [Map.get_mapBy _ (by simpa using hc)]; simp
  have hrs : ∀ c, c ∈ aged.rows ↔ c ∈ s.rows := by subst hag; simp
  have hcall : aged.calls = s.calls := by subst hag; rfl
  have hk : ∀ c, callOf aged c = callOf s c := by intro c; simp only [callOf, hcall]
  have hsc : aged.scenario = s.scenario := by subst hag; rfl
  have hm : aged.mailbox = s.mailbox := by subst hag; rfl
  have hlate : aged.late = s.late := by subst hag; rfl
  have hco : aged.convs = s.convs := by subst hag; rfl
  have hst : aged.stopped = s.stopped := by subst hag; rfl
  have hrc : aged.receipts = s.receipts := by subst hag; rfl
  have hon : aged.online = s.online := by subst hag; rfl
  clear hag
  have hlist := inv.ledger.listed
  have mem : ∀ c, c ∈ (Quint.List.select (callsInOrder aged) fun c => decide ((Map.get aged.rows c).lease = 1)) ↔
      c ∈ s.mailbox ∧ (callOf s c).op ≠ "none" ∧ (rowOf aged c).lease = 1 := by
    intro c; rw [List.mem_select, mem_callsInOrder, hm, hk]; simp [and_assoc]
  have nd : (Quint.List.select (callsInOrder aged) fun c => decide ((Map.get aged.rows c).lease = 1)).Nodup := by
    unfold List.select callsInOrder List.select; rw [hm]; exact (h.once.filter _).filter _
  dsimp only
  generalize hl : (Quint.List.select (callsInOrder aged) fun c => decide ((Map.get aged.rows c).lease = 1)) = l at mem nd ⊢
  obtain ⟨q, each⟩ := fold_touch (s := aged)
    (f := fun acc c => if ((Map.get aged.calls c).waiting && decide ((Map.get aged.calls c).op = "consume")) = true then
      mailboxProtocol.call (mailboxProtocol.abandon acc c) c "reconcile" true
      else markUnconfirmed (mailboxProtocol.abandon acc c) c)
    (P := fun c row call => row.overdue = (rowOf aged c).overdue ∧
      (row.status = "claimed" ∧ row.lease = 3 ∧ call.op = "reconcile" ∧ call.reply = "" ∨
       row.status = "unconfirmed" ∧ row.lease = (rowOf aged c).lease ∧ call.op = "none"))
    l aged nd (Quiet.refl aged) (fun _ _ => ⟨rfl, rfl⟩) (fun acc c hc hr hk q => by
      have hca := (hrs c).mpr (hlist c ((mem c).mp hc).1).1
      have left := quiet_abandon q hca hr hk
      have hcr : c ∈ acc.rows := (q.rows c).mpr hca
      split
      · refine ⟨⟨left.scenario, left.mailbox, left.online, left.convs, left.receipts, left.stopped, ?_, left.late⟩, ?_, ?_⟩
        · intro d; have := left.rows d; simp only [mailboxProtocol.call, mailboxProtocol.abandon] at this ⊢; grind
        · simp only [mailboxProtocol.call, mailboxProtocol.abandon, rowOf, callOf, Map.get_put_self, LEASE_TICKS] at hr ⊢
          rw [hr]; simp
        · intro d hd
          simp only [mailboxProtocol.call, mailboxProtocol.abandon, rowOf, callOf]
          exact ⟨Map.get_put_of_ne _ hd.symm, (Map.get_put_of_ne _ hd.symm).trans (Map.get_put_of_ne _ hd.symm)⟩
      · refine ⟨⟨left.scenario, left.mailbox, left.online, left.convs, left.receipts, left.stopped, ?_, left.late⟩, ?_, ?_⟩
        · intro d; have := left.rows d; simp only [markUnconfirmed, mailboxProtocol.abandon] at this ⊢; grind
        · simp only [markUnconfirmed, mailboxProtocol.abandon, rowOf, callOf, Map.get_put_self, Map.get_setBy_self, NO_CALL] at hr ⊢
          rw [hr]; simp
        · intro d hd
          simp only [markUnconfirmed, mailboxProtocol.abandon, rowOf, callOf]
          exact ⟨Map.get_setBy_of_ne _ hd.symm, Map.get_put_of_ne _ hd.symm⟩)
  generalize Quint.List.foldl l aged _ = b at q each ⊢
  have hbr : ∀ c, c ∈ b.rows ↔ c ∈ s.rows := fun c => (q.rows c).trans (hrs c)
  have hbm : b.mailbox = s.mailbox := q.mailbox.trans hm
  have hbs : b.scenario = s.scenario := q.scenario.trans hsc
  -- 每条指令这一拍之后的样子
  have view : ∀ c ∈ s.rows, (rowOf b c).overdue = (rowOf s c).overdue ∧
      ((callOf s c).op ≠ "none" ∧ (rowOf s c).status = "claimed" ∧ 1 < (rowOf s c).lease ∧
        ((rowOf b c).status = "claimed" ∧ (rowOf b c).lease = 3 ∧ (callOf b c).op = "reconcile" ∧ (callOf b c).reply = "" ∨
         (rowOf b c).status = "unconfirmed" ∧ (rowOf b c).lease = 1 ∧ (callOf b c).op = "none" ∨
         (rowOf b c).status = "claimed" ∧ 1 < (rowOf b c).lease ∧ callOf b c = callOf s c) ∨
       (callOf s c).op = "none" ∧ (rowOf b c).status = (rowOf s c).status ∧ (rowOf b c).lease = 0 ∧ callOf b c = callOf s c) := by
    intro c hc
    have e := each c
    have hq := h.queued c hc
    have held := h.held c hc
    have spare := h.spare c hc
    have lease := h.lease c hc
    have hrw := hrow c hc
    have hmc := mem c
    rw [hk] at e
    clear each mem hrow hk nd q
    by_cases hcl : c ∈ l
    · have e := e.1 hcl; have hmc := hmc.mp hcl; rw [hrw] at e hmc; grind
    · have e := e.2 hcl; rw [e.1, e.2, hrw]; rw [hrw] at hmc; grind
  have hlb : ∀ c ∈ b.mailbox, c ∈ b.rows := by rw [hbm]; exact fun c hc => (hbr c).mpr (hlist c hc).1
  clear each mem nd
  refine ⟨?_, fun c hc hop => ?_⟩
  case refine_2 =>
    have := view c hc
    by_cases on : b.online = true
    · have := (dispatch_spec hlb on).1.each c; grind
    · rw [dispatch_offline on]; grind
  refine ⟨.dispatch ⟨hbm ▸ h.once, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ ⟨hbs, hbr,
      ⟨s.mailbox, [], by simp [hbm], _root_.List.Sublist.refl _, by simp⟩, fun d hd _ => hbm ▸ hd, ?_, ?_, ?_, ?_⟩ hlb,
    .dispatch (.deaf (q.convs.trans hco) (q.stopped.trans hst) (q.receipts.trans hrc) ?_ ?_) hlb⟩
  · intro c hc; have := view c ((hbr c).mp hc); have := h.queued c ((hbr c).mp hc); rw [hbm]; grind
  · intro c hc; have := view c ((hbr c).mp hc); grind
  · intro c hc; have := view c ((hbr c).mp hc); grind
  · intro c hc; have := view c ((hbr c).mp hc); grind
  · intro c hc; have := view c ((hbr c).mp hc); have := h.ops c ((hbr c).mp hc); grind
  · intro off c hc; have := view c ((hbr c).mp hc)
    have := h.offline (by rw [← hon, ← q.online]; exact off) c ((hbr c).mp hc); grind
  · refine slots_mono h hbs fun c hc hh => ⟨(hbr c).mp hc, ?_⟩
    have := view c ((hbr c).mp hc); simp only [Holding] at *; grind
  · intro c hc; have := view c (hlist c hc).1; grind
  · intro c hc; have := view c (hlist c hc).1; grind
  · intro c hc; have := view c (hlist c hc).1; grind
  · intro c hc; have := view c (hlist c hc).1; grind
  · intro m hm
    have hm := q.late m hm
    rw [hlate, hk, hrs] at hm
    exact hm.imp id fun h' => ⟨h'.1, h'.2.1, h'.2.2.1, h'.2.2.2.trans (by rw [hrow m.cmd h'.1])⟩
  · intro _ c hc _; exact (view c (hlist c hc).1).1

/-- 只有引擎一侧的任务和副作用变了。 -/
structure Inner (s t : State_) : Prop where
  scenario : t.scenario = s.scenario
  mailbox : t.mailbox = s.mailbox
  online : t.online = s.online
  rows : t.rows = s.rows
  calls : t.calls = s.calls
  late : t.late = s.late
  receipts : t.receipts = s.receipts
  convs : t.convs = s.convs
  stopped : t.stopped = s.stopped

theorem Inner.trans {s t u : State_} (h : Inner s t) (h' : Inner t u) : Inner s u := by
  obtain ⟨_, _, _, _, _, _, _, _, _⟩ := h
  obtain ⟨_, _, _, _, _, _, _, _, _⟩ := h'
  constructor <;> simp only [*]

theorem inner_promote (s : State_) (conv : String) : Inner s (promote s conv) := by
  rcases promote_cases s conv with h | ⟨_, _, h⟩ <;> rw [h] <;> constructor <;> rfl

theorem inner_finish (s : State_) (r status : String) : Inner s (finish s r status) :=
  Inner.trans (by constructor <;> rfl) (inner_promote _ _)

theorem inner_finishAll (s : State_) (l : _root_.List String) (status : String) :
    Inner s (Quint.List.foldl l s fun acc r => mailboxProtocol.finish acc r status) :=
  foldl_keeps (P := Inner s) (fun acc r _ h => h.trans (inner_finish acc r status)) (by constructor <;> rfl)

theorem inner_work (s : State_) : Inner s (work s) := by
  unfold mailboxProtocol.work; dsimp only
  split
  · constructor <;> rfl
  split <;> constructor <;> rfl

theorem inner_stop (s : State_) (conv r : String) : Inner s (stopRun s conv r) := by
  unfold stopRun; dsimp only
  split
  · constructor <;> rfl
  split
  · exact inner_finish _ _ _
  · constructor <;> rfl

theorem Lost.inner {s t u : State_} (l : Lost s t) (h1 : u.scenario = t.scenario) (h2 : u.mailbox = t.mailbox)
    (h3 : u.convs = t.convs) (h4 : u.receipts = t.receipts) (h5 : u.stopped = t.stopped) (h6 : u.rows = t.rows)
    (h7 : ∀ m ∈ u.late, m ∈ t.late) (h8 : u.calls = t.calls) : Lost s u := by
  obtain ⟨k1, k2, k3, k4, k5, k6, k7, k8⟩ := l
  refine ⟨h1.trans k1, h2.trans k2, h3.trans k3, h4.trans k4, h5.trans k5, by simpa only [h6] using k6,
    fun m hm => k7 m (h7 m hm), by simpa only [rowOf, callOf, h6, h8] using k8⟩

theorem Inv.lost_restart {s : State_} (inv : Inv s) (h : Lined s) :
    Lost s (restartHost s) ∧ (restartHost s).online ≠ true := by
  unfold restartHost
  dsimp only
  have fin := inner_finishAll { loseConnection s with late := Set.ofList [] }
    (Quint.List.select s.runOrder fun r => isActive (Map.get s.runs r) && decide ((Map.get s.runs r).status ≠ "pending")) "unknown"
  generalize Quint.List.foldl _ _ _ = u at fin ⊢
  obtain ⟨k1, k2, k3, k4, k5, k6, k7, k8, k9⟩ := fin
  exact ⟨(inv.lost h).inner k1 k2 k8 k7 k9 k4 (by rw [k6]; simp) k5, by rw [k3]; simp [loseConnection, goOffline]⟩

/-- 引擎一侧先动一动，再断线，与直接断线一样。 -/
theorem Lost.before {s u t : State_} (i : Inner s u) (l : Lost u t) : Lost s t := by
  obtain ⟨k1, k2, k3, k4, k5, k6, k7, k8⟩ := l
  obtain ⟨i1, i2, i3, i4, i5, i6, i7, i8, i9⟩ := i
  simp only [rowOf, callOf, i1, i2, i3, i4, i5, i6, i7, i8, i9] at *
  exact ⟨k1, k2, k3, k4, k5, k6, k7, k8⟩

/-- 信箱与认领都没动；应答可能变了。 -/
structure Same (s t : State_) : Prop where
  scenario : t.scenario = s.scenario
  mailbox : t.mailbox = s.mailbox
  online : t.online = s.online
  rows : t.rows = s.rows
  ops : ∀ c, (callOf t c).op = (callOf s c).op
  replies : ∀ c ∈ s.rows, (callOf s c).op = "reconcile" → (callOf t c).reply = (callOf s c).reply ∨
    (callOf t c).reply = "committed" ∨ (callOf t c).reply = "expired"

theorem Same.advances {s t : State_} (m : Same s t) (h : Lined s) (f : Front s) : Advances s t := by
  obtain ⟨hsc, hm, ho, hr, hops, hrep⟩ := m
  have hrow : ∀ c, rowOf t c = rowOf s c := by intro c; simp only [rowOf, hr]
  have hsl := slots_mono (t := t) h hsc (fun c hc hh => by simpa only [Holding, hrow, hr] using And.intro hc hh)
  obtain ⟨once, queued, lease, spare, held, ops, offline, slots⟩ := h
  refine ⟨⟨hm ▸ once, ?_, ?_, ?_, ?_, ?_, ?_, hsl⟩, ?_,
    ⟨hsc, by simp [hr], ⟨s.mailbox, [], by simp [hm], _root_.List.Sublist.refl _, by simp⟩, fun d hd _ => hm ▸ hd, ?_, ?_, ?_, ?_⟩⟩
  · simpa only [hr, hrow, hm] using queued
  · simpa only [hr, hrow] using lease
  · simpa only [hr, hrow, hops] using spare
  · simpa only [hr, hrow, hops] using held
  · intro c hc; rw [hr] at hc; have := ops c hc; have := hrep c hc; have := hops c; grind
  · simpa only [hr, hrow, ho] using offline
  · intro on c hc hu h0 hready
    rw [hr] at hc; rw [hrow] at hu h0
    exact full_mono hsc (fun x hx hh => by simpa only [Holding, hrow, hr] using And.intro hx hh)
      (f (ho ▸ on) c hc hu h0 (ready_back hsc (fun p hp hup => by simpa only [hrow, hr] using And.intro hp hup)
        (fun p hb => by rw [before_same hm]; exact hb) hready))
  · intro c _; rw [hrow]; exact id
  · intro c _ _; rw [hrow]
  · intro c _ _ h0; rw [hrow]; exact Or.inr h0
  · intro c _ h0 _; rw [hops, h0]; decide

theorem Inner.goes {s t : State_} (i : Inner s t) (h : Lined s) (f : Front s) : Goes s t :=
  ⟨Same.advances ⟨i.scenario, i.mailbox, i.online, i.rows, by simp [callOf, i.calls],
      fun c _ _ => Or.inl (by simp only [callOf, i.calls])⟩ h f,
    .deaf i.convs i.stopped i.receipts (by rw [i.late]; exact fun m hm => Or.inl hm)
      (by intro _ c _ _; simp only [rowOf, i.rows])⟩

/-- 宿主机处理一条指令，对网关与别的指令意味着什么。 -/
structure Told (s : State_) (c op : String) (overdue : Bool) (d : Handled) : Prop where
  scenario : d.state.scenario = s.scenario
  mailbox : d.state.mailbox = s.mailbox
  online : d.state.online = s.online
  rows : d.state.rows = s.rows
  calls : d.state.calls = s.calls
  late : ∀ m ∈ d.state.late, m ∈ s.late
  convs : ∀ v ∈ s.convs, v ∈ d.state.convs
  stopped : ∀ r ∈ s.stopped, r ∈ d.state.stopped
  others : ∀ x, x ≠ c → receiptOf d.state x = receiptOf s x
  reply : op ≠ "consume" → d.reply = "committed" ∨ d.reply = "expired"
  closes : receiptOf d.state c = "closed" → receiptOf s c = "closed" ∨ op ≠ "consume" ∨ overdue = true ∨
    (commandOf s c).conv ∉ s.convs
  commits : (commandOf s c).kind = "stop" → receiptOf d.state c = "committed" →
    receiptOf s c = "committed" ∨ (stopCovers s c = true → (commandOf s c).task ∈ d.state.stopped)

/-- 先做 `u`，再记下回执。 -/
theorem Told.recorded {s u : State_} {c op receipt reply : String} {overdue : Bool} (i : Inner { s with convs := u.convs, stopped := u.stopped } u)
    (hc : ∀ v ∈ s.convs, v ∈ u.convs) (hs : ∀ r ∈ s.stopped, r ∈ u.stopped)
    (h1 : op ≠ "consume" → reply = "committed" ∨ reply = "expired")
    (h2 : receipt = "closed" → op ≠ "consume" ∨ overdue = true ∨ (commandOf s c).conv ∉ s.convs)
    (h3 : (commandOf s c).kind = "stop" → receipt = "committed" →
      stopCovers s c = true → (commandOf s c).task ∈ u.stopped) :
    Told s c op overdue { state := record u c receipt, reply := reply } := by
  have hrc : ∀ x, receiptOf (record u c receipt) x = if c = x then receipt else receiptOf s x := by
    intro x; rw [record_receipt]; simp only [receiptOf, i.receipts]
  refine ⟨i.scenario, i.mailbox, i.online, i.rows, i.calls, ?_, hc, hs, ?_, h1, ?_, ?_⟩
  · intro m hm
    have : m ∈ u.late := by simp only [mailboxProtocol.record] at hm; grind
    rw [i.late] at this; exact this
  · intro x hx; rw [hrc, ite_eq_right (Ne.symm hx)]
  · rw [hrc, ite_eq_left rfl]; exact fun h => Or.inr (h2 h)
  · rw [hrc, ite_eq_left rfl]; exact fun hk h => Or.inr (h3 hk h)

theorem Told.nothing {s : State_} {c op reply : String} {overdue : Bool}
    (h1 : op ≠ "consume" → reply = "committed" ∨ reply = "expired") :
    Told s c op overdue { state := s, reply := reply } :=
  ⟨rfl, rfl, rfl, rfl, rfl, fun _ h => h, fun _ h => h, fun _ h => h, fun _ _ => rfl, h1, Or.inl, fun _ => Or.inl⟩

theorem Told.closed {s : State_} {c op reply : String} {overdue : Bool}
    (h1 : op ≠ "consume" → reply = "committed" ∨ reply = "expired")
    (h2 : op ≠ "consume" ∨ overdue = true ∨ (commandOf s c).conv ∉ s.convs) :
    Told s c op overdue { state := close s c, reply := reply } := by
  unfold mailboxProtocol.close
  split
  · exact .recorded (u := s) (by constructor <;> rfl) (fun _ h => h) (fun _ h => h) h1 (fun _ => h2) (by simp)
  · exact .nothing h1

theorem told (s : State_) (c op : String) (overdue : Bool) : Told s c op overdue (handle s c op overdue) := by
  unfold mailboxProtocol.handle
  split
  case isFalse h =>
    have h : op ≠ "consume" := by simpa using h
    unfold handleReconcile
    split
    · exact .nothing fun _ => Or.inl rfl
    · exact .closed (fun _ => Or.inr rfl) (Or.inl h)
  case isTrue h =>
  have h : op = "consume" := by simpa using h
  subst h
  have nc : ∀ {reply : String}, "consume" ≠ "consume" → reply = "committed" ∨ reply = "expired" := fun h => absurd rfl h
  unfold handleConsume
  dsimp only
  split
  · exact .nothing nc
  split
  case isTrue h => exact .closed nc (Or.inr (Or.inl h))
  split
  case isTrue h =>
    refine .closed nc (Or.inr (Or.inr ?_))
    simp only [Bool.and_eq_true, Bool.not_eq_true', decide_eq_true_eq] at h
    have := h.2; intro hm; simp [hm] at this
  split
  · exact .nothing nc
  split
  case isTrue hk =>
    have hk : (commandOf s c).kind = "create" := by simpa using hk
    exact .recorded (by constructor <;> rfl) (by simp; grind) (fun _ h => h) nc (by simp) (by simp [hk])
  split
  case isTrue hk =>
    have hk : (commandOf s c).kind = "submit" := by simpa using hk
    have i : Inner s (if decide ((Map.get s.runs (commandOf s c).task).status = "none") = true then
        promote { s with
          runs := Map.put s.runs (commandOf s c).task { NO_RUN with conv := (commandOf s c).conv, status := "queued" }
          runOrder := s.runOrder ++ [(commandOf s c).task] } (commandOf s c).conv else s) := by
      split
      · exact Inner.trans (by constructor <;> rfl) (inner_promote _ _)
      · constructor <;> rfl
    exact .recorded ⟨i.1, i.2, i.3, i.4, i.5, i.6, i.7, rfl, rfl⟩ (by rw [i.convs]; exact fun _ h => h)
      (by rw [i.stopped]; exact fun _ h => h) nc (by simp) (by simp [hk])
  split
  case isTrue hk =>
    have i := inner_stop s (commandOf s c).conv (commandOf s c).task
    refine .recorded ⟨i.1, i.2, i.3, i.4, i.5, i.6, i.7, rfl, rfl⟩ (by rw [i.convs]; exact fun _ h => h) ?_ nc (by simp) ?_
    · intro r hr; dsimp only; split <;> simp [hr]
    · intro _ _ hcov; dsimp only; rw [hcov]; simp
  split
  · exact .recorded (by constructor <;> rfl) (fun _ h => h) (fun _ h => h) nc (by simp) (by simp_all)
  · exact .nothing nc

theorem Told.goes {s t : State_} {c op : String} {overdue : Bool} {d : Handled} (told : Told s c op overdue d)
    (h : Lined s) (f : Front s) (same : Same d.state t) (hc : t.convs = d.state.convs) (hs : t.stopped = d.state.stopped)
    (hr : t.receipts = d.state.receipts) (hl : ∀ m ∈ t.late, m ∈ d.state.late)
    (hq : op ≠ "consume" ∨ overdue = true ∨ (commandOf s c).conv ∉ s.convs → Closable s c)
    (hreq : Requested s c) : Goes s t := by
  have same : Same s t := ⟨same.scenario.trans told.scenario, same.mailbox.trans told.mailbox, same.online.trans told.online,
    same.rows.trans told.rows, fun x => (same.ops x).trans (by simp only [callOf, told.calls]), fun x hx hop => by
      have := same.replies x (told.rows ▸ hx); simpa only [callOf, told.calls] using this (by simpa only [callOf, told.calls] using hop)⟩
  refine ⟨same.advances h f, ⟨hc ▸ told.convs, hs ▸ told.stopped, fun m hm => Or.inl (told.late m (hl m hm)),
    by intro _ x _ _; simp only [rowOf, same.rows], ?_, ?_, ?_⟩⟩
  · intro x _ hx
    simp only [receiptOf, hr] at hx
    by_cases hxc : x = c
    · subst hxc; exact (told.closes hx).imp id hq
    · exact Or.inl ((told.others x hxc) ▸ hx)
  · intro x _ hk hx
    simp only [receiptOf, hr] at hx
    by_cases hxc : x = c
    · subst hxc; rw [hs]; exact told.commits hk hx
    · exact Or.inl ((told.others x hxc) ▸ hx)
  · intro x hx
    simp only [receiptOf, hr]
    exact told.others x fun h => hx (h ▸ hreq)

/-- 一直离线：只有逾期标记变了。 -/
theorem Goes.stayOffline {s t : State_} (h : Lined s) (inv : Inv s) (off : ¬ s.online = true)
    (i : Inner s { t with rows := s.rows }) (hr : ∀ c, c ∈ t.rows ↔ c ∈ s.rows)
    (hrow : ∀ c ∈ s.rows, ∃ overdue, rowOf t c = { rowOf s c with overdue := overdue }) : Goes s t := by
  obtain ⟨hsc, hm, ho, -, hcall, hl, hrc, hco, hst⟩ := i
  simp only at hsc hm ho hcall hl hrc hco hst
  have hk : ∀ c, callOf t c = callOf s c := by intro c; simp only [callOf, hcall]
  have hsl := slots_mono (t := t) h hsc (fun c hc hh => ⟨(hr c).mp hc, by
    obtain ⟨_, e⟩ := hrow c ((hr c).mp hc); simpa only [Holding, e] using hh⟩)
  have hlist := inv.ledger.listed
  obtain ⟨once, queued, lease, spare, held, ops, offline, slots⟩ := h
  refine ⟨⟨⟨hm ▸ once, ?_, ?_, ?_, ?_, ?_, ?_, hsl⟩, fun on => absurd (ho ▸ on) off,
    ⟨hsc, hr, ⟨s.mailbox, [], by simp [hm], _root_.List.Sublist.refl _, by simp⟩, fun d hd _ => hm ▸ hd, ?_, ?_, ?_, ?_⟩⟩,
    .deaf hco hst hrc (by rw [hl]; exact fun m hm => Or.inl hm) (fun on => absurd on off)⟩
  · intro c hc; obtain ⟨_, e⟩ := hrow c ((hr c).mp hc); rw [e, hm]; exact queued c ((hr c).mp hc)
  · intro c hc; obtain ⟨_, e⟩ := hrow c ((hr c).mp hc); rw [e]; exact lease c ((hr c).mp hc)
  · intro c hc; obtain ⟨_, e⟩ := hrow c ((hr c).mp hc); rw [e, hk]; exact spare c ((hr c).mp hc)
  · intro c hc; obtain ⟨_, e⟩ := hrow c ((hr c).mp hc); rw [e, hk]; exact held c ((hr c).mp hc)
  · intro c hc; rw [hk]; exact ops c ((hr c).mp hc)
  · intro _ c hc; obtain ⟨_, e⟩ := hrow c ((hr c).mp hc); rw [e]; exact offline off c ((hr c).mp hc)
  · intro c hc; obtain ⟨_, e⟩ := hrow c (hlist c hc).1; rw [e]; exact id
  · intro c hc _; obtain ⟨_, e⟩ := hrow c (hlist c hc).1; rw [e]
  · intro c hc _ h0; obtain ⟨_, e⟩ := hrow c (hlist c hc).1; rw [e]; exact Or.inr h0
  · intro c hc h0 _; rw [hk, h0]; decide

/-- 每一步之后排队的规律仍在。 -/
theorem goes_step {SCENARIOS} {th : Theory SCENARIOS} {s t : State (FieldAbstractType SCENARIOS)} (inv : Inv s.s)
    (h : Lined s.s) (f : Front s.s) (hstep : Step th s t) : Goes s.s t.s := by
  have keys : ∀ c, c ∈ Map.keys s.s.rows → c ∈ s.s.rows := by simp
  have called : ∀ c, c ∈ Map.keys s.s.calls → c ∈ s.s.rows := by simp [inv.ledger.calls]
  have quiet : ∀ {u : State_}, Advances s.s u → u.convs = s.s.convs → u.stopped = s.s.stopped → u.receipts = s.s.receipts →
      u.late = s.s.late → (∀ c ∈ s.s.mailbox, Unsettled (rowOf u c) → (rowOf u c).overdue = (rowOf s.s c).overdue) →
      Goes s.s u := fun a h1 h2 h3 h4 h5 => ⟨a, .deaf h1 h2 h3 (by rw [h4]; exact fun m hm => Or.inl hm) fun _ => h5⟩
  have same : Inner s.s s.s := by constructor <;> rfl
  cases hstep
  case Submit c hc ha =>
    have a := Advances.submit h f inv (keys c hc) ha
    have hcm : c ∉ s.s.mailbox := fun hm => (inv.ledger.listed c hm).2 ha
    refine quiet a ?_ ?_ ?_ ?_ ?_ <;> unfold mailboxProtocol.submit <;> dsimp only <;> split <;>
      (try split) <;> (try rfl)
    all_goals intro d hd _
    all_goals have hcd : c ≠ d := fun h => hcm (h ▸ hd)
    all_goals simp only [rowOf, mailboxProtocol.call, Map.get_put_of_ne _ hcd]
  case Resend => exact same.goes h f
  case Cancel c hc hp =>
    exact .conclude h inv (keys c hc) (Or.inl hp) (by simp) rfl
  case Connect => exact .connect h inv
  case Disconnect => exact (inv.lost h).goes (by simp [loseConnection, goOffline]) h inv
  case GatewayCrash => exact (lost_of_fold inv h fun _ _ => Or.inr rfl).goes (by simp [goOffline]) h inv
  case StayOffline _ off =>
    refine Goes.stayOffline h inv off (by constructor <;> rfl) ?_ ?_
    · intro c; simp
    · intro c hc; exact ⟨_, Map.get_mapBy _ (by simpa using hc)⟩
  case HostHandles c hc hop hr =>
    refine (told s.s c _ _).goes h f ⟨rfl, rfl, rfl, rfl, ?_, ?_⟩ rfl rfl rfl (fun _ h => h) ?_ (Or.inl hop)
    · intro x; simp only [callOf, (told s.s c _ _).calls, Map.get_put]; split
      · rename_i h; rw [h]
      · rfl
    · intro x hx hx'
      simp only [callOf, (told s.s c _ _).calls, Map.get_put] at hx' ⊢
      by_cases hxc : c = x
      · subst hxc
        rw [ite_eq_left rfl]
        exact Or.inr ((told s.s c _ _).reply (by rw [hx']; decide))
      · rw [ite_eq_right hxc]; exact Or.inl rfl
    · rintro (h1 | h1 | h1)
      · exact Or.inl ⟨hop, h1⟩
      · exact Or.inr (Or.inl h1)
      · exact Or.inr (Or.inr (Or.inl h1))
  case HostHandlesLate m hm =>
    refine (told s.s m.cmd m.op m.overdue).goes h f ⟨rfl, rfl, rfl, rfl, fun _ => rfl, fun _ _ _ => Or.inl rfl⟩ rfl rfl rfl
      (fun x hx => by simp at hx; exact hx.1) ?_ (Or.inr ⟨m, hm, rfl⟩)
    rintro (h1 | h1 | h1)
    · exact Or.inr (Or.inr (Or.inr ⟨m, hm, rfl, Or.inl h1⟩))
    · exact Or.inr (Or.inr (Or.inr ⟨m, hm, rfl, Or.inr h1⟩))
    · exact Or.inr (Or.inr (Or.inl h1))
  case GatewayReceives c hc hr => exact .receive h f inv (called c hc) hr
  case Tick => exact (Goes.tick h inv).1
  case Work => exact (inner_work s.s).goes h f
  case HostCrash => exact (inv.lost_restart h).1.goes (inv.lost_restart h).2 h inv
  case CrashWhileWorking reached _ hw _ hk =>
    have after := inv.work hw
    have i := inner_work s.s
    have g := i.goes h f
    split
    · have l := after.lost_restart g.advances.lined
      exact (Lost.before i l.1).goes l.2 h inv
    · have i : Inner s.s { work s.s with runs := Map.setBy (work s.s).runs (nextEffect s.s).task fun task =>
          { task with starts := task.starts - 1 } } := i.trans (by constructor <;> rfl)
      have back := after.unreached hw hk rfl (inv.engine.steady _).starts.1
      have l := back.lost_restart (i.goes h f).advances.lined
      exact (Lost.before i l.1).goes l.2 h inv
  case TurnStarted => exact Inner.goes (by constructor <;> rfl) h f
  case AskApproval => exact Inner.goes (by constructor <;> rfl) h f
  case TurnFinished => exact (inner_finish _ _ _).goes h f
  case EarlyStopTimeout => exact (inner_finishAll _ _ _).goes h f
  case Retry => exact Inner.goes (by constructor <;> rfl) h f

/-! ### 已生效的停止 -/

theorem before_back {s t : State_} (m : Moves s t) {p c : String} (hc : c ∈ s.mailbox) (h : isBefore t p c = true) :
    isBefore s p c = true := by
  obtain ⟨l, l', hm, hsub, hnew⟩ := m.cut
  rw [isBefore_iff] at h ⊢
  obtain ⟨a, b, hab, hp, hcb⟩ := h
  have hcl : c ∉ l' := fun h => hnew c h hc
  rw [hm] at hab
  rcases _root_.List.append_eq_append_iff.mp hab with ⟨k, rfl, rfl⟩ | ⟨k, rfl, rfl⟩
  · exact absurd (by simp [hcb]) hcl
  · obtain ⟨r1, r2, hr, h1, h2⟩ := _root_.List.append_sublist_iff.mp hsub
    have : c ∈ k := by simpa [hcl] using hcb
    exact ⟨r1, r2, hr, h1.subset hp, h2.subset this⟩

/-- 停止一旦记为“已提交”，排在它前面、提交同一任务的那次提交就已经停下。 -/
abbrev Obeyed (s : State_) : Prop :=
  ∀ c ∈ s.rows, (commandOf s c).kind = "stop" → receiptOf s c = "committed" →
    ∀ p ∈ s.rows, commandOf s p = { commandOf s c with kind := "submit" } → isBefore s p c = true →
      (commandOf s c).task ∈ s.stopped

theorem Obeyed.step {s t : State_} (o : Obeyed s) (inv : Inv s) (h : Lined s) (g : Goes s t) : Obeyed t := by
  have m := g.advances.moves
  have e := g.hears
  have hcmd := commandOf_same m.scenario
  intro c hc hk hr p hp hpc hb
  have hc := (m.rows c).mp hc
  have hp := (m.rows p).mp hp
  rw [hcmd] at hk hpc ⊢
  have hcm : c ∈ s.mailbox := Classical.byContradiction fun hn => by
    have ha : (rowOf s c).status = "absent" := Classical.byContradiction fun h' => hn (h.queued c hc h')
    have un := inv.ledger.untouched c hc (Or.inr (Or.inr ⟨ha, .stop hk⟩))
    rw [e.unheard c un.2, un.1] at hr; simp at hr
  have hb := before_back m hcm hb
  rcases e.commits c hc hk hr with h1 | h1
  · exact e.stopped _ (o c hc hk h1 p hp hpc hb)
  · refine h1 ?_
    simp only [stopCovers, Bool.or_eq_true, Set.exists_eq_true]
    refine Or.inr ⟨p, by simpa using hp, ?_⟩
    simp only [Bool.and_eq_true, decide_eq_true_eq]
    exact ⟨hpc, hb⟩

/-- 安全性之外，时间上的推理还要用到的规律。 -/
structure Sound (s : State_) : Prop where
  inv : Inv s
  lined : Lined s
  front : Front s
  obeyed : Obeyed s

theorem Sound.initial {scenario : Scenario} : Sound (initialState scenario) := by
  have row : ∀ c, c ∈ (initialState scenario).rows → rowOf (initialState scenario) c = NO_ROW := by
    intro c hc; simp only [rowOf, initialState] at hc ⊢; exact Map.get_mapBy _ (by simpa using hc)
  have calls : ∀ c, c ∈ (initialState scenario).rows → callOf (initialState scenario) c = NO_CALL := by
    intro c hc; simp only [callOf, initialState] at hc ⊢; exact Map.get_mapBy _ (by simpa using hc)
  refine ⟨Inv.initial, ⟨by simp [initialState], ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩, fun on => by simp [initialState] at on, ?_⟩
  · intro c hc h; rw [row c hc] at h; simp [NO_ROW] at h
  · intro c hc; rw [row c hc]; decide
  · intro c hc; rw [row c hc]; simp [NO_ROW]
  · intro c hc; rw [calls c hc]; simp [NO_CALL]
  · intro c hc; rw [calls c hc]; simp [NO_CALL]
  · intro _ c hc; rw [row c hc]; rfl
  · intro lane h0
    have := inFlight_zero (t := initialState scenario) (fun c hc => by rw [row c hc]; rfl) lane
    omega
  · intro c _ _ _ p _ _ hb
    have := (before_mem hb).1; simp [initialState] at this

theorem Sound.step {SCENARIOS} {th : Theory SCENARIOS} {s t : State (FieldAbstractType SCENARIOS)} (h : Sound s.s)
    (hstep : Step th s t) : Sound t.s :=
  have g := goes_step h.inv h.lined h.front hstep
  ⟨h.inv.step hstep, g.advances.lined, g.advances.front, h.obeyed.step h.inv h.lined g⟩

/-! ## 停止最终必有结果

这一段说的是一次无穷长的运行，不再是一步。Lean 里直接写前提和结论，不借助公平性算子。 -/

/-- 一次运行：从初始状态出发，每个时刻走一步，或者什么也没发生。 -/
structure Run.Valid {SCENARIOS} (th : Theory SCENARIOS) (σ : Nat → State (FieldAbstractType SCENARIOS)) : Prop where
  start : Initial th (σ 0)
  next : ∀ n, σ (n + 1) = σ n ∨ Step th (σ n) (σ (n + 1))

/-- 前提：从时刻 `N` 起网络安定下来。没有这个前提，机器永远不上线，什么指令也不会有结果。 -/
structure Calm {SCENARIOS} (σ : Nat → State (FieldAbstractType SCENARIOS)) (N : Nat) : Prop where
  /-- 每条车道至少有一个名额。 -/
  slots : ∀ n ≥ N, ∀ lane, 1 ≤ slotsOf (σ n).s lane
  /-- 宿主机一直连着网关。 -/
  online : ∀ n ≥ N, (σ n).s.online = true
  /-- 网关发出的每一次调用，都在它被放弃之前得到应答，应答也送到了。 -/
  answered : ∀ n ≥ N, ∀ c ∈ (σ n).s.rows, (callOf (σ n).s c).op ≠ "none" → ∃ m ≥ n,
    (∀ k, n ≤ k → k ≤ m → (callOf (σ k).s c).op = (callOf (σ n).s c).op) ∧
    (callOf (σ m).s c).reply ≠ "" ∧ (σ (m + 1)).s = receiveReply (σ m).s c
  /-- 时钟在走：一份租约要么已经归零，要么还会再过一拍。 -/
  clock : ∀ n ≥ N, ∀ c ∈ (σ n).s.rows, 0 < (rowOf (σ n).s c).lease → ∃ m ≥ n,
    (rowOf (σ m).s c).lease = 0 ∨ (σ (m + 1)).s = tick (σ m).s

section
variable {SCENARIOS} {th : Theory SCENARIOS} {σ : Nat → State (FieldAbstractType SCENARIOS)} {N : Nat}

theorem Run.Valid.sound (v : Run.Valid th σ) : ∀ n, Sound (σ n).s := by
  intro n
  induction n with
  | zero => have h := v.start; generalize σ 0 = s at h; cases h; exact .initial
  | succ n ih =>
    rcases v.next n with h | h
    · rw [h]; exact ih
    · exact ih.step h

theorem Goes.refl {s : State_} (h : Lined s) (f : Front s) : Goes s s := Inner.goes (by constructor <;> rfl) h f

theorem Run.Valid.goes (v : Run.Valid th σ) (n : Nat) : Goes (σ n).s (σ (n + 1)).s := by
  have sound := v.sound n
  rcases v.next n with h | h
  · rw [h]; exact .refl sound.lined sound.front
  · exact goes_step sound.inv sound.lined sound.front h

/-- 排在 `c` 之前、还没结清的指令。 -/
def ahead (s : State_) (c : String) : _root_.List String :=
  (s.mailbox.takeWhile fun x => decide (x ≠ c)).filter fun x => isUnsettled (rowOf s x)

theorem takeWhile_sublist {c : String} {l m : _root_.List String} (h : _root_.List.Sublist l m) (nd : m.Nodup)
    (hc : c ∈ l) : _root_.List.Sublist (l.takeWhile fun x => decide (x ≠ c)) (m.takeWhile fun x => decide (x ≠ c)) := by
  induction h with
  | slnil => simp
  | cons x h ih =>
    have nd := _root_.List.nodup_cons.mp nd
    have hx : x ≠ c := fun e => nd.1 (e ▸ h.subset hc)
    rw [_root_.List.takeWhile_cons]; simp only [hx, ne_eq, not_false_eq_true, decide_true, ite_true]
    exact .cons _ (ih nd.2 hc)
  | cons_cons x h ih =>
    have nd := _root_.List.nodup_cons.mp nd
    rw [_root_.List.takeWhile_cons, _root_.List.takeWhile_cons]
    by_cases hx : x = c
    · simp [hx]
    · simp only [hx, ne_eq, not_false_eq_true, decide_true, ite_true]
      exact .cons_cons _ (ih nd.2 (by simpa [Ne.symm hx] using hc))

theorem takeWhile_mem {c x : String} {l : _root_.List String} (h : x ∈ l.takeWhile fun x => decide (x ≠ c)) : x ∈ l :=
  (_root_.List.takeWhile_sublist _).subset h

/-- 前面没结清的只会变少。 -/
theorem ahead_shrinks {s t : State_} (m : Moves s t) (nd : s.mailbox.Nodup) {c : String} (hc : c ∈ s.mailbox)
    (ht : c ∈ t.mailbox) : _root_.List.Sublist (ahead t c) (ahead s c) := by
  obtain ⟨l, l', hm, hsub, hnew⟩ := m.cut
  have hcl : c ∈ l := by
    rw [hm] at ht; rcases _root_.List.mem_append.mp ht with h | h
    · exact h
    · exact absurd hc (hnew c h)
  have same : (t.mailbox.takeWhile fun x => decide (x ≠ c)) = l.takeWhile fun x => decide (x ≠ c) := by
    rw [hm]
    obtain ⟨a, b, rfl⟩ := _root_.List.append_of_mem hcl
    clear hm hsub
    induction a with
    | nil => simp
    | cons x a ih =>
      simp only [_root_.List.cons_append, _root_.List.takeWhile_cons]
      split
      · rw [ih (by simp)]
      · rfl
  have sub := takeWhile_sublist hsub nd hcl
  unfold ahead
  rw [same]
  have : (l.takeWhile fun x => decide (x ≠ c)).filter (fun x => isUnsettled (rowOf t x)) =
      ((l.takeWhile fun x => decide (x ≠ c)).filter fun x => isUnsettled (rowOf s x)).filter fun x => isUnsettled (rowOf t x) := by
    rw [_root_.List.filter_filter]
    apply _root_.List.filter_congr
    intro x hx
    have := m.rises x (hsub.subset (takeWhile_mem hx))
    by_cases h : isUnsettled (rowOf t x) = true
    · rw [h, (isUnsettled_iff _).mpr (this ((isUnsettled_iff _).mp h))]; rfl
    · simp [h]
  rw [this]
  exact _root_.List.filter_sublist.trans (sub.filter _)

/-- 前面没有没结清的，就已经就绪，而且排在它前面的都结清了。 -/
theorem first_ready {s : State_} (h : Lined s) {c : String} (hc : c ∈ s.mailbox) (ha : ahead s c = []) :
    isReady s c = true ∧ ∃ a b, s.mailbox = a ++ c :: b ∧ ∀ x ∈ a, ¬ Unsettled (rowOf s x) := by
  obtain ⟨a, b, hab⟩ := _root_.List.append_of_mem hc
  have nd := h.once
  have hca : c ∉ a := by rw [hab] at nd; have := _root_.List.nodup_append.mp nd; grind
  have hcb : c ∉ b := by rw [hab] at nd; have := _root_.List.nodup_append.mp nd; grind
  have hw : (s.mailbox.takeWhile fun x => decide (x ≠ c)) = a := by
    rw [hab, _root_.List.takeWhile_append_of_pos (by intro x hx; simp; rintro rfl; exact hca hx)]; simp
  have settled : ∀ x ∈ a, ¬ Unsettled (rowOf s x) := by
    intro x hx hu
    have : x ∈ ahead s c := by unfold ahead; rw [hw]; exact _root_.List.mem_filter.mpr ⟨hx, (isUnsettled_iff _).mpr hu⟩
    rw [ha] at this; simp at this
  refine ⟨?_, a, b, hab, settled⟩
  rw [isReady_iff]
  intro p _ hu _ _ hb
  rw [isBefore_iff] at hb
  obtain ⟨a', b', hab', hp, hcb'⟩ := hb
  refine settled p ?_ hu
  rw [hab] at hab'
  rcases _root_.List.append_eq_append_iff.mp hab' with ⟨k, rfl, h2⟩ | ⟨k, rfl, h2⟩
  · rcases k with _ | ⟨y, k⟩
    · simpa using hp
    · simp only [_root_.List.cons_append, _root_.List.cons.injEq] at h2
      exact absurd (by rw [h2.2]; simp [hcb']) hcb
  · simp [hp]

/-- 已经结清。 -/
abbrev Done (s : State_) (c : String) : Prop := ¬ Unsettled (rowOf s c)

theorem done_or_kept {s t : State_} (g : Goes s t) (h : Lined t) {c : String} (hr : c ∈ s.rows) :
    Done t c ∨ c ∈ t.mailbox := by
  by_cases hu : Unsettled (rowOf t c)
  · exact Or.inr (h.queued c ((g.advances.moves.rows c).mpr hr) (by grind))
  · exact Or.inl hu

theorem Run.Valid.rows (v : Run.Valid th σ) (c : String) {n m : Nat} (h : n ≤ m) :
    c ∈ (σ m).s.rows ↔ c ∈ (σ n).s.rows := by
  induction h with
  | refl => rfl
  | step _ ih => exact ((v.goes _).advances.moves.rows c).trans ih

theorem dispatch_done {b : State_} (hl : ∀ d ∈ b.mailbox, d ∈ b.rows) {c : String} (h : Done b c) :
    Done (dispatchReady b) c := by
  by_cases on : b.online = true
  · have := (dispatch_spec hl on).1.each c; grind
  · rw [dispatch_offline on]; exact h

/-- 收到最终的应答：这一条就此结清，让出名额，然后重新派发。 -/
theorem receive_frees {s : State_} (h : Sound s) {c : String} (hc : c ∈ s.rows) (hr : (callOf s c).reply ≠ "")
    (hn : (callOf s c).reply ≠ "closed") : ∃ b, receiveReply s c = dispatchReady b ∧ Lined b ∧ Moves s b ∧
      b.online = s.online ∧ (∀ d ∈ b.mailbox, d ∈ b.rows) ∧ Done b c ∧ ∀ d, d ≠ c → rowOf b d = rowOf s d := by
  have inv := h.inv
  have hop : (callOf s c).op ≠ "none" := fun h => hr (inv.ledger.silent c hc h)
  have hu : Unsettled (rowOf s c) := Or.inr (Or.inl (inv.ledger.calling c hc hop))
  have reply := inv.ledger.reply c hc
  have settled : ∀ status, ¬ Unsettled { NO_ROW with status := status } → ∃ b, settle s c status = dispatchReady b ∧
      Lined b ∧ Moves s b ∧ b.online = s.online ∧ (∀ d ∈ b.mailbox, d ∈ b.rows) ∧ Done b c ∧
      ∀ d, d ≠ c → rowOf b d = rowOf s d := by
    intro status hs
    obtain ⟨h1, h2⟩ := h.lined.conclude inv hc hu hs rfl
    refine ⟨_, rfl, h1, h2, rfl, ?_, ?_, ?_⟩
    · exact fun d hd => (Map.mem_put _ _ _ _).mpr (Or.inr (inv.ledger.listed d hd).1)
    · simpa only [Done, rowOf, Map.get_put_self] using hs
    · intro d hd; exact Map.get_put_of_ne _ hd.symm
  have dropped : ¬ Lasting (commandOf s c) → ∃ b, forget s c = dispatchReady b ∧
      Lined b ∧ Moves s b ∧ b.online = s.online ∧ (∀ d ∈ b.mailbox, d ∈ b.rows) ∧ Done b c ∧
      ∀ d, d ≠ c → rowOf b d = rowOf s d := by
    intro hk
    obtain ⟨h1, h2⟩ := h.lined.drop hc hk hu rfl
    refine ⟨_, rfl, h1, h2, rfl, ?_, ?_, ?_⟩
    · exact fun d hd => (Map.mem_put _ _ _ _).mpr (Or.inr (inv.ledger.listed d ((List.mem_select _ _ _).mp hd).1).1)
    · simp only [Done, rowOf, Map.get_put_self]; decide
    · intro d hd; exact Map.get_put_of_ne _ hd.symm
  unfold receiveReply
  dsimp only
  split
  · exact settled _ (by simp)
  split
  · exact settled _ (by simp)
  split
  · split
    · exact settled _ (by simp)
    · exact dropped (by grind)
  split
  · rename_i h; exact absurd (by simpa using h) hn
  · exact dropped (by grind)

theorem receive_done {s : State_} (h : Sound s) {c : String} (hc : c ∈ s.rows) (hr : (callOf s c).reply ≠ "")
    (hn : (callOf s c).reply ≠ "closed") : Done (receiveReply s c) c := by
  obtain ⟨b, hb, _, _, _, hl, hd, _⟩ := receive_frees h hc hr hn
  rw [hb]; exact dispatch_done hl hd

/-- 在途的请求最终得到一次作数的应答；中途至多改为对账一次。 -/
theorem final_answer (v : Run.Valid th σ) (calm : Calm σ N) {n : Nat} (hn : N ≤ n) {c : String} (hc : c ∈ (σ n).s.rows)
    (hop : (callOf (σ n).s c).op ≠ "none") : ∃ m ≥ n, c ∈ (σ m).s.rows ∧ (callOf (σ m).s c).op ≠ "none" ∧
      (callOf (σ m).s c).reply ≠ "" ∧ (callOf (σ m).s c).reply ≠ "closed" ∧ (σ (m + 1)).s = receiveReply (σ m).s c := by
  have direct : ∀ n ≥ N, c ∈ (σ n).s.rows → (callOf (σ n).s c).op = "reconcile" → ∃ m ≥ n, c ∈ (σ m).s.rows ∧
      (callOf (σ m).s c).op ≠ "none" ∧ (callOf (σ m).s c).reply ≠ "" ∧ (callOf (σ m).s c).reply ≠ "closed" ∧
      (σ (m + 1)).s = receiveReply (σ m).s c := by
    intro n hn hc hop
    obtain ⟨m, hm, same, hr, hs⟩ := calm.answered n hn c hc (by rw [hop]; decide)
    have hcm := (v.rows c hm).mpr hc
    have hopm : (callOf (σ m).s c).op = "reconcile" := (same m hm (Nat.le_refl m)).trans hop
    have := (v.sound m).lined.ops c hcm
    exact ⟨m, hm, hcm, by rw [hopm]; decide, hr, by grind, hs⟩
  obtain ⟨m, hm, same, hr, hs⟩ := calm.answered n hn c hc hop
  have hcm := (v.rows c hm).mpr hc
  have hopm : (callOf (σ m).s c).op ≠ "none" := by rw [same m hm (Nat.le_refl m)]; exact hop
  by_cases hcl : (callOf (σ m).s c).reply = "closed"
  · have again : (callOf (σ (m + 1)).s c).op = "reconcile" := by
      rw [hs]; unfold receiveReply; simp only [callOf] at hcl; simp [hcl, callOf, mailboxProtocol.call]
    obtain ⟨m', hm', rest⟩ := direct (m + 1) (by omega) ((v.rows c (by omega)).mpr hc) again
    exact ⟨m', by omega, rest⟩
  · exact ⟨m, hm, hcm, hopm, hr, hcl, hs⟩

theorem called_settles (v : Run.Valid th σ) (calm : Calm σ N) {n : Nat} (hn : N ≤ n) {c : String} (hc : c ∈ (σ n).s.rows)
    (hop : (callOf (σ n).s c).op ≠ "none") : ∃ m ≥ n, Done (σ m).s c := by
  obtain ⟨m, hm, hcm, _, hr, hcl, hs⟩ := final_answer v calm hn hc hop
  exact ⟨m + 1, by omega, by rw [hs]; exact receive_done (v.sound m) hcm hr hcl⟩

/-- 一条没结清的指令，在有变化之前一直原样等着，前面的只会变少。 -/
theorem waits (v : Run.Valid th σ) {n : Nat} {c : String} (hc : c ∈ (σ n).s.mailbox) {k : Nat} (hk : n ≤ k) :
    (∃ j, n ≤ j ∧ j ≤ k ∧ Done (σ j).s c) ∨
    Unsettled (rowOf (σ k).s c) ∧ c ∈ (σ k).s.mailbox ∧ _root_.List.Sublist (ahead (σ k).s c) (ahead (σ n).s c) ∧
      ((callOf (σ n).s c).op = "none" → (∃ j, n ≤ j ∧ j ≤ k ∧ (callOf (σ j).s c).op ≠ "none") ∨
        (callOf (σ k).s c).op = "none" ∧ ((rowOf (σ n).s c).lease = 0 → (rowOf (σ k).s c).lease = 0)) := by
  have hr := ((v.sound n).inv.ledger.listed c hc).1
  induction hk with
  | refl =>
    by_cases hu : Unsettled (rowOf (σ n).s c)
    · exact Or.inr ⟨hu, hc, .refl _, fun h => Or.inr ⟨h, id⟩⟩
    · exact Or.inl ⟨n, Nat.le_refl _, Nat.le_refl _, hu⟩
  | @step k hk ih =>
    have hk : n ≤ k := hk
    rcases ih with ⟨j, h1, h2, h3⟩ | ⟨hu, hm, hsub, hcall⟩
    · exact Or.inl ⟨j, h1, by omega, h3⟩
    have g := v.goes k
    by_cases hu' : Unsettled (rowOf (σ (k + 1)).s c)
    case neg => exact Or.inl ⟨k + 1, by omega, by omega, hu'⟩
    have hm' : c ∈ (σ (k + 1)).s.mailbox :=
      (done_or_kept g (v.sound (k + 1)).lined ((v.rows c hk).mpr hr)).resolve_left fun h => h hu'
    refine Or.inr ⟨hu', hm', (ahead_shrinks g.advances.moves (v.sound k).lined.once hm hm').trans hsub, fun hop => ?_⟩
    rcases hcall hop with ⟨j, h1, h2, h3⟩ | ⟨h1, h2⟩
    · exact Or.inl ⟨j, h1, by omega, h3⟩
    by_cases hop' : (callOf (σ (k + 1)).s c).op = "none"
    · exact Or.inr ⟨hop', fun h0 => (g.advances.moves.rests c hm h1 (h2 h0)).resolve_left fun h => h hop'⟩
    · exact Or.inl ⟨k + 1, by omega, by omega, hop'⟩

/-- 排在最前、没有租约：占着名额的总会让出来，让出来的第一个就给它。 -/
theorem idle_first_settles (v : Run.Valid th σ) (calm : Calm σ N) {n : Nat} (hn : N ≤ n) {c : String}
    (hc : c ∈ (σ n).s.mailbox) (hu : Unsettled (rowOf (σ n).s c)) (ha : ahead (σ n).s c = [])
    (hop : (callOf (σ n).s c).op = "none") (h0 : (rowOf (σ n).s c).lease = 0) : ∃ m ≥ n, Done (σ m).s c := by
  have snd := v.sound n
  have hr := (snd.inv.ledger.listed c hc).1
  have full := snd.front (calm.online n hn) c hr hu h0 (first_ready snd.lined hc ha).1
  rw [Ne, hasSlot_iff] at full
  have := calm.slots n hn (laneOf (σ n).s c)
  obtain ⟨d, hd⟩ := exists_holder (s := (σ n).s) (lane := laneOf (σ n).s c) (by omega)
  rw [mem_holders] at hd
  have hdop : (callOf (σ n).s d).op ≠ "none" := (snd.lined.spare d hd.1 hd.2.1.2).resolve_right fun h => by
    have := hd.2.1.1; rw [h.1] at this; simp at this
  obtain ⟨m, hm, hdm, hdopm, hrep, hcl, hs⟩ := final_answer v calm hn hd.1 hdop
  have hNm : N ≤ m := by omega
  rcases waits v hc hm with ⟨j, h1, _, h3⟩ | ⟨hum, hcm, hsub, hcall⟩
  · exact ⟨j, h1, h3⟩
  rcases hcall hop with ⟨j, h1, _, h3⟩ | ⟨hopm, hlm⟩
  · obtain ⟨m', hm', hdone⟩ := called_settles v calm (n := j) (by omega) ((v.rows c h1).mpr hr) h3
    exact ⟨m', by omega, hdone⟩
  have hlm := hlm h0
  have sndm := v.sound m
  have hdc : d ≠ c := by rintro rfl; exact hdopm hopm
  obtain ⟨b, hb, lb, mb, ob, hlb, hdone, others⟩ := receive_frees sndm hdm hrep hcl
  have hrow := others c hdc.symm
  have hub : Unsettled (rowOf b c) := by rw [hrow]; exact hum
  have hcr : c ∈ b.rows := (mb.rows c).mpr ((v.rows c hm).mpr hr)
  have hcb : c ∈ b.mailbox := lb.queued c hcr (by grind)
  have hab : ahead b c = [] := by
    have h1 := ahead_shrinks mb sndm.lined.once hcm hcb
    rw [ha] at hsub
    have h2 := _root_.List.sublist_nil.mp hsub
    rw [h2] at h1; exact _root_.List.sublist_nil.mp h1
  obtain ⟨ready, a, b', hmail, settled⟩ := first_ready lb hcb hab
  -- `d` 与 `c` 同在一条车道
  have cmd : ∀ k, n ≤ k → (σ k).s.scenario = (σ n).s.scenario := by
    intro k hk
    induction hk with
    | refl => rfl
    | step _ ih => exact (v.goes _).advances.moves.scenario.trans ih
  have cmdm := commandOf_same (cmd m hm)
  have cmdb := commandOf_same mb.scenario
  have hdh : d ∈ holders (σ m).s (laneOf (σ n).s c) := by
    rw [mem_holders]
    have held := sndm.lined.held d hdm hdopm
    refine ⟨hdm, ⟨held.1, by omega⟩, ?_⟩
    simp only [laneOf, cmdm]; exact hd.2.2
  have drop := inFlight_drop (t := b) hdh (by
    intro x hx
    rw [mem_holders] at hx ⊢
    have hxd : x ≠ d := by rintro rfl; exact hdone (Or.inr (Or.inl hx.2.1.1))
    refine ⟨⟨(mb.rows x).mp hx.1, ?_, ?_⟩, hxd⟩
    · have := hx.2.1; simp only [Holding, others x hxd] at this; exact this
    · have := hx.2.2; simp only [laneOf, cmdb] at this; exact this)
  have bound := sndm.lined.slots (laneOf (σ n).s c) (by have := calm.slots m hNm (laneOf (σ n).s c); omega)
  have free : hasSlot b c = true := by
    rw [hasSlot_iff]
    simp only [laneOf, slotsOf, cmdb, cmdm, mb.scenario] at *
    omega
  have sent := dispatch_first hlb (ob.trans (calm.online m hNm)) hmail settled hub (by rw [hrow]; exact hlm) ready free
  rw [← hb, ← hs] at sent
  obtain ⟨m', hm', hdone⟩ := called_settles v calm (n := m + 1) (by omega) ((v.rows c (by omega)).mpr hr) sent
  exact ⟨m', by omega, hdone⟩

/-- 排在最前的总会结清。 -/
theorem first_settles (v : Run.Valid th σ) (calm : Calm σ N) {n : Nat} (hn : N ≤ n) {c : String}
    (hc : c ∈ (σ n).s.mailbox) (hu : Unsettled (rowOf (σ n).s c)) (ha : ahead (σ n).s c = []) :
    ∃ m ≥ n, Done (σ m).s c := by
  have hr := ((v.sound n).inv.ledger.listed c hc).1
  by_cases hop : (callOf (σ n).s c).op = "none"
  case neg => exact called_settles v calm hn hr hop
  by_cases h0 : (rowOf (σ n).s c).lease = 0
  · exact idle_first_settles v calm hn hc hu ha hop h0
  have := (v.sound n).lined.lease c hr
  obtain ⟨m, hm, hs⟩ := calm.clock n hn c hr (by omega)
  rcases waits v hc hm with ⟨j, h1, _, h3⟩ | ⟨hum, hcm, hsubm, hcall⟩
  · exact ⟨j, h1, h3⟩
  rcases hcall hop with ⟨j, h1, _, h3⟩ | ⟨hopm, _⟩
  · obtain ⟨m', hm', hdone⟩ := called_settles v calm (n := j) (by omega) ((v.rows c h1).mpr hr) h3
    exact ⟨m', by omega, hdone⟩
  rcases hs with hs | hs
  · rw [ha] at hsubm
    obtain ⟨m', hm', hdone⟩ := idle_first_settles v calm (n := m) (by omega) hcm hum (_root_.List.sublist_nil.mp hsubm) hopm hs
    exact ⟨m', by omega, hdone⟩
  have ticked := (Goes.tick (v.sound m).lined (v.sound m).inv).2 c ((v.rows c hm).mpr hr) hopm
  rw [← hs] at ticked
  have hr' : c ∈ (σ (m + 1)).s.rows := (v.rows c (by omega)).mpr hr
  by_cases hop' : (callOf (σ (m + 1)).s c).op = "none"
  case neg =>
    obtain ⟨m', hm', hdone⟩ := called_settles v calm (n := m + 1) (by omega) hr' hop'
    exact ⟨m', by omega, hdone⟩
  rcases waits v hc (show n ≤ m + 1 by omega) with ⟨j, h1, _, h3⟩ | ⟨hu', hc', hsub, _⟩
  · exact ⟨j, h1, h3⟩
  rw [ha] at hsub
  obtain ⟨m', hm', hdone⟩ := idle_first_settles v calm (n := m + 1) (by omega) hc' hu' (_root_.List.sublist_nil.mp hsub) hop'
    (ticked.resolve_left fun h => h hop')
  exact ⟨m', by omega, hdone⟩

theorem ahead_head {s : State_} (nd : s.mailbox.Nodup) {c d : String} {l : _root_.List String} (h : ahead s c = d :: l) :
    d ∈ s.mailbox ∧ Unsettled (rowOf s d) ∧ ahead s d = [] := by
  have hd : d ∈ ahead s c := by rw [h]; simp
  have hd := _root_.List.mem_filter.mp hd
  refine ⟨takeWhile_mem hd.1, (isUnsettled_iff _).mp hd.2, ?_⟩
  obtain ⟨a, b, hab, hskip, _, _⟩ := _root_.List.filter_eq_cons_iff.mp h
  have hpre : s.mailbox = a ++ d :: (b ++ s.mailbox.dropWhile fun x => decide (x ≠ c)) := by
    have := (_root_.List.takeWhile_append_dropWhile (p := fun x => decide (x ≠ c)) (l := s.mailbox)).symm
    rw [hab] at this; simpa using this
  have hda : d ∉ a := by rw [hpre] at nd; have := _root_.List.nodup_append.mp nd; grind
  unfold ahead
  rw [hpre, _root_.List.takeWhile_append_of_pos (by intro x hx; simp; rintro rfl; exact hda hx)]
  simpa using hskip

/-- **每条指令最终都有结果。** 在安定期里，凡是没结清的指令，不管前面排着多少条、有几个会话和多少个名额，
都会在有限步之内结清。 -/
theorem every_command_settles (v : Run.Valid th σ) (calm : Calm σ N) {n : Nat} (hn : N ≤ n) {c : String}
    (hc : c ∈ (σ n).s.rows) (hu : Unsettled (rowOf (σ n).s c)) : ∃ m ≥ n, Done (σ m).s c := by
  have hcm := (v.sound n).lined.queued c hc (by grind)
  generalize hk : (ahead (σ n).s c).length = k
  induction k using Nat.strongRecOn generalizing n with
  | ind k ih =>
    rcases ha : ahead (σ n).s c with _ | ⟨d, l⟩
    · exact first_settles v calm hn hcm hu ha
    obtain ⟨hdm, hdu, hda⟩ := ahead_head (v.sound n).lined.once ha
    obtain ⟨m, hm, hdone⟩ := first_settles v calm hn hdm hdu hda
    rcases waits v hcm hm with ⟨j, h1, _, h3⟩ | ⟨hum, hcmm, hsub, _⟩
    · exact ⟨j, h1, h3⟩
    have shorter : (ahead (σ m).s c).length < k := by
      refine Nat.lt_of_le_of_ne (hk ▸ hsub.length_le) fun e => ?_
      have same := hsub.eq_of_length (e.trans hk.symm)
      have : d ∈ ahead (σ m).s c := by rw [same, ha]; simp
      exact hdone ((isUnsettled_iff _).mp (_root_.List.mem_filter.mp this).2)
    obtain ⟨m', hm', h'⟩ := ih _ shorter (n := m) (by omega) ((v.rows c hm).mpr hc) hum hcmm rfl
    exact ⟨m', by omega, h'⟩

/-- 停止 `c` 还来得及生效：没有逾期，会话存在，宿主机没有给它封过口，也没有会让它封口的请求在路上。 -/
structure Timely (s : State_) (c : String) : Prop where
  due : (rowOf s c).overdue = false
  conv : (commandOf s c).conv ∈ s.convs
  unsealed : receiptOf s c ≠ "closed"
  asked : (callOf s c).op ≠ "reconcile"
  late : ∀ m ∈ s.late, m.cmd = c → m.op = "consume" ∧ m.overdue = false

theorem Timely.open {s t : State_} (h : Timely s c) (g : Goes s t) (snd : Sound s) (hc : c ∈ s.rows) :
    receiptOf t c ≠ "closed" := by
  intro hr
  rcases g.hears.closes c hc hr with h1 | h1 | h1 | h1 | ⟨m, hm, h1, h2⟩
  · exact h.unsealed h1
  · have := snd.lined.ops c hc; have := h.asked; grind
  · have := h.due; rw [h1] at this; simp at this
  · exact h1 h.conv
  · have := h.late m hm h1; grind

/-- 安定期里，来得及的停止一直来得及，直到它有了结果；结果只会是“已提交”，或者用户自己撤回。 -/
theorem stays_timely (v : Run.Valid th σ) (calm : Calm σ N) {n : Nat} (hn : N ≤ n) {c : String}
    (hc : c ∈ (σ n).s.rows) (hk : (commandOf (σ n).s c).kind = "stop") (hu : Unsettled (rowOf (σ n).s c))
    (ht : Timely (σ n).s c) {k : Nat} (h : n ≤ k) : (commandOf (σ k).s c).kind = "stop" ∧
    ((∃ j, n ≤ j ∧ j ≤ k ∧ ((rowOf (σ j).s c).status = "committed" ∨ (rowOf (σ j).s c).status = "cancelled")) ∨
      Unsettled (rowOf (σ k).s c) ∧ Timely (σ k).s c) := by
  induction h with
  | refl => exact ⟨hk, Or.inr ⟨hu, ht⟩⟩
  | @step k h ih =>
    have h : n ≤ k := h
    have g := v.goes k
    have snd := v.sound k
    have snd' := v.sound (k + 1)
    have hcmd := commandOf_same g.advances.moves.scenario
    refine ⟨by rw [hcmd]; exact ih.1, ?_⟩
    rcases ih.2 with ⟨j, h1, h2, h3⟩ | ⟨huk, htk⟩
    · exact Or.inl ⟨j, h1, by omega, h3⟩
    have hck := (v.rows c h).mpr hc
    have hck' := (v.rows c (show n ≤ k + 1 by omega)).mpr hc
    have hm := snd.lined.queued c hck (by grind)
    have hm' := g.advances.moves.kept c hm (.stop ih.1)
    have unsealed := htk.open g snd hck
    by_cases hu' : Unsettled (rowOf (σ (k + 1)).s c)
    case neg =>
      refine Or.inl ⟨k + 1, by omega, Nat.le_refl _, ?_⟩
      have := snd'.inv.ledger.known c hck'
      have := (snd'.inv.ledger.listed c hm').2
      have := snd'.inv.ledger.closed c hck'
      grind
    have asked : (callOf (σ (k + 1)).s c).op ≠ "reconcile" := by
      rcases snd.lined.ops c hck with h0 | h0 | h0
      · exact g.advances.moves.asks c hm h0 (.stop ih.1)
      · obtain ⟨m, hkm, same, hr, hs⟩ := calm.answered k (by omega) c hck (by rw [h0]; decide)
        rcases Nat.eq_or_lt_of_le hkm with e | hlt
        · subst e
          have reply := snd.inv.ledger.reply c hck
          have := htk.unsealed
          exact absurd hu' (by rw [hs]; exact receive_done snd hck hr (by grind))
        · rw [same (k + 1) (by omega) hlt, h0]; decide
      · exact absurd h0.1 htk.asked
    refine Or.inr ⟨hu', ?_, ?_, unsealed, asked, ?_⟩
    · rw [g.hears.overdue (calm.online k (by omega)) c hm hu']; exact htk.due
    · rw [hcmd]; exact g.hears.convs _ htk.conv
    · intro m hml hmc
      rcases g.hears.late m hml with h1 | ⟨_, h1, h2, h3⟩
      · exact htk.late m h1 hmc
      · rw [hmc] at h1 h2 h3
        have := snd.lined.ops c hck; have := htk.asked; have := htk.due
        grind

/-- 停止 `c` 已经生效：宿主机记下了它，它所针对的任务不在排队、启动、执行或等待审批。
用户此后明确要求的重试不算；任务编号须只用于一次提交。 -/
structure TookEffect (s : State_) (c : String) : Prop where
  committed : (rowOf s c).status = "committed" ∧ receiptOf s c = "committed"
  halted : ∀ p ∈ s.rows, commandOf s p = { commandOf s c with kind := "submit" } → isBefore s p c = true →
    Single s (commandOf s c).task → Halted s (commandOf s c).task

theorem took_effect {s : State_} (h : Sound s) {c : String} (hc : c ∈ s.rows) (hk : (commandOf s c).kind = "stop")
    (hs : (rowOf s c).status = "committed") : TookEffect s c :=
  have hr := h.inv.ledger.committed c hc hs
  ⟨⟨hs, hr⟩, fun p hp hpc hb single => h.inv.engine.halted _ (h.obeyed c hc hk hr p hp hpc hb) single⟩

/-- **停止必定生效。** 在安定期里，来得及的停止要么被用户撤回，要么在有限步之内生效，而且从那以后一直有效。 -/
theorem timely_stop_takes_effect (v : Run.Valid th σ) (calm : Calm σ N) {n : Nat} (hn : N ≤ n) {c : String}
    (hc : c ∈ (σ n).s.rows) (hk : (commandOf (σ n).s c).kind = "stop") (hu : Unsettled (rowOf (σ n).s c))
    (ht : Timely (σ n).s c) :
    (∃ m ≥ n, (rowOf (σ m).s c).status = "cancelled") ∨ ∃ m ≥ n, ∀ k ≥ m, TookEffect (σ k).s c := by
  obtain ⟨m, hm, hdone⟩ := every_command_settles v calm hn hc hu
  obtain ⟨j, h1, _, h3⟩ := (stays_timely v calm hn hc hk hu ht hm).2.resolve_right fun h => hdone h.1
  rcases h3 with h3 | h3
  case inr => exact Or.inl ⟨j, h1, h3⟩
  refine Or.inr ⟨j, h1, fun k hjk => ?_⟩
  have hnk : n ≤ k := Nat.le_trans h1 hjk
  have hkind := (stays_timely v calm hn hc hk hu ht hnk).1
  refine took_effect (v.sound k) ((v.rows c hnk).mpr hc) hkind ?_
  clear hnk hkind
  induction hjk with
  | refl => exact h3
  | @step k hjk ih =>
    have hjk : j ≤ k := hjk
    have hm := (v.sound k).lined.queued c ((v.rows c (Nat.le_trans h1 hjk)).mpr hc) (by rw [ih]; decide)
    rw [(v.goes k).advances.moves.settled c hm (by rw [Unsettled, ih]; decide), ih]

/-- 安定期里提交的停止都来得及。 -/
theorem submitted_stop_takes_effect (v : Run.Valid th σ) (calm : Calm σ N) {n : Nat} (hn : N ≤ n) {c : String}
    (hc : c ∈ (σ n).s.rows) (hk : (commandOf (σ n).s c).kind = "stop") (hrow : rowOf (σ n).s c = NO_ROW)
    (hconv : (commandOf (σ n).s c).conv ∈ (σ n).s.convs) (hs : (σ (n + 1)).s = submit (σ n).s c) :
    (∃ m > n, (rowOf (σ m).s c).status = "cancelled") ∨ ∃ m > n, ∀ k ≥ m, TookEffect (σ k).s c := by
  have snd := v.sound n
  have g := v.goes n
  have hcmd := commandOf_same g.advances.moves.scenario
  have ha : (rowOf (σ n).s c).status = "absent" := by rw [hrow]; rfl
  have un := snd.inv.ledger.untouched c hc (Or.inr (Or.inr ⟨ha, .stop hk⟩))
  have quiet : ∀ m ∈ (σ n).s.late, m.cmd ≠ c := fun m hm e => un.2 (Or.inr ⟨m, hm, e⟩)
  have hop : (callOf (σ n).s c).op = "none" := Classical.byContradiction fun h => un.2 (Or.inl h)
  have allowed : offlineAllowed (commandOf (σ n).s c) = true := (offlineAllowed_iff _).mpr (.stop hk)
  have view : Unsettled (rowOf (submit (σ n).s c) c) ∧ (rowOf (submit (σ n).s c) c).overdue = false ∧
      (callOf (submit (σ n).s c) c).op ≠ "reconcile" ∧ (submit (σ n).s c).late = (σ n).s.late := by
    unfold submit
    simp only [rowOf, callOf] at hrow hop
    dsimp only
    rw [allowed]
    split
    · simp only [rowOf, callOf, mailboxProtocol.call, hrow, NO_ROW, Map.get_put_self]; simp [Unsettled]
    · simp only [ite_true, rowOf, callOf, hop, NO_ROW, Map.get_put_self]; simp [Unsettled]
  rw [← hs] at view
  obtain ⟨hu, due, asked, late⟩ := view
  have ht : Timely (σ (n + 1)).s c := by
    refine ⟨due, by rw [hcmd]; exact g.hears.convs _ hconv, ?_, asked, by rw [late]; exact fun m hm e => absurd e (quiet m hm)⟩
    rw [g.hears.unheard c un.2, un.1]; decide
  rcases timely_stop_takes_effect v calm (n := n + 1) (by omega) ((v.rows c (by omega)).mpr hc) (by rw [hcmd]; exact hk) hu ht with
    ⟨m, hm, h⟩ | ⟨m, hm, h⟩
  · exact Or.inl ⟨m, hm, h⟩
  · exact Or.inr ⟨m, hm, h⟩

end

/-! ## 其余三条安全不变量的任意规模证明 -/

theorem reachable_sound_slots : ∀ {SCENARIOS} (th : Theory SCENARIOS) s,
    (relationalTransitionSystem SCENARIOS).reachable th s →
    Sound s.s ∧ 0 ≤ s.s.scenario.orderedSlots ∧ 0 ≤ s.s.scenario.controlSlots := by
  refine reachable_induction
    (fun _ s => Sound s.s ∧ 0 ≤ s.s.scenario.orderedSlots ∧ 0 ≤ s.s.scenario.controlSlots)
    (fun _ _ _ h => by
      cases h with
      | init _ _ ho hc => exact ⟨Sound.initial, ho, hc⟩)
    (fun _ s t _ h hstep => by
      have g := goes_step h.1.inv h.1.lined h.1.front hstep
      exact ⟨h.1.step hstep, by rw [g.advances.moves.scenario]; exact h.2⟩)

theorem readyIsDispatched_holds : holds% readyIsDispatched := by
  intro _ th s h
  obtain ⟨snd, ho, hc⟩ := reachable_sound_slots th s h
  simp [readyIsDispatched]
  intro c hon hcm
  by_cases hu : isUnsettled (Map.get s.s.rows c) = true
  · by_cases hl : 0 < (Map.get s.s.rows c).lease
    · exact Or.inl (Or.inl (Or.inr hl))
    · by_cases hr : isReady s.s c = true
      · right
        have hu' : Unsettled (rowOf s.s c) := by simpa [rowOf, isUnsettled_iff] using hu
        have hge0 := snd.lined.lease c hcm
        have hl0 : (rowOf s.s c).lease = 0 := by simp only [rowOf] at *; omega
        have hns := snd.front hon c hcm hu' hl0 hr
        rw [Ne, hasSlot_iff] at hns
        have hle := snd.lined.slots (laneOf s.s c) (by unfold slotsOf; split <;> assumption)
        have heq : inFlight s.s (laneOf s.s c) = slotsOf s.s (laneOf s.s c) := by omega
        unfold laneOf slotsOf at heq
        constructor
        · intro hord; rw [show isOrdered (commandOf s.s c) = true from hord] at heq; simp only [ite_true] at heq; exact heq
        · intro hord; rw [show isOrdered (commandOf s.s c) = false from hord] at heq; simp only [Bool.false_eq_true, ite_false] at heq; exact heq
      · exact Or.inl (Or.inr (Bool.eq_false_iff.mpr hr))
  · exact Or.inl (Or.inl (Or.inl (Bool.eq_false_iff.mpr hu)))

/-- 在途的指令必处于就绪态。 -/
abbrev CallsReady (s : State_) : Prop :=
  ∀ c ∈ s.rows, (callOf s c).op ≠ "none" → isReady s c = true

theorem CallsReady.of_inner {s t : State_} (cr : CallsReady s) (i : Inner s t) : CallsReady t := by
  intro c hc hop
  rw [i.rows] at hc; rw [callOf, i.calls] at hop
  have hr := cr c hc hop
  rw [isReady_iff] at hr ⊢
  intro p hp hup hconv hmw hbef
  rw [i.rows] at hp; rw [rowOf, i.rows] at hup
  rw [commandOf_same i.scenario] at hconv hmw; rw [before_same i.mailbox] at hbef
  exact hr p hp hup hconv hmw hbef

theorem isReady_of_moves {s t : State_} (m : Moves s t) (h : Lined s) {c : String}
    (hc : c ∈ s.rows) (hna : (rowOf s c).status ≠ "absent") (hr : isReady s c = true) :
    isReady t c = true := by
  rw [isReady_iff] at hr ⊢
  have hcm : c ∈ s.mailbox := h.queued c hc hna
  intro p hp hup hconv hmw hbef
  have hb := before_back m hcm hbef
  have hpm := (before_mem hb).1
  have hps := (m.rows p).mp hp
  have hups := m.rises p hpm hup
  have hcmd := commandOf_same m.scenario
  rw [hcmd] at hconv hmw
  exact hr p hps hups hconv hmw hb

theorem CallsReady.dispatch {s : State_} (cr : CallsReady s)
    (hl : ∀ c ∈ s.mailbox, c ∈ s.rows) : CallsReady (dispatchReady s) := by
  by_cases on : s.online = true
  case neg => rw [dispatch_offline on]; exact cr
  obtain ⟨d, _, _⟩ := dispatch_spec hl on
  generalize dispatchReady s = t at d
  have hready_s : ∀ c ∈ s.rows, isReady s c = true → isReady t c = true := by
    intro c _ hr
    rw [isReady_iff] at hr ⊢
    intro p hp hup hconv hmw hbef
    have hps := (d.rows p).mp hp
    have hcmd := commandOf_same d.scenario
    rw [hcmd] at hconv hmw
    have hbef' : isBefore s p c = true := by rw [← before_same d.mailbox]; exact hbef
    have hups : Unsettled (rowOf s p) := by have := d.each p; grind
    exact hr p hps hups hconv hmw hbef'
  intro c hc hop
  have hcs := (d.rows c).mp hc
  rcases d.each c with ⟨_, hcall⟩ | ⟨⟨_, _, _, hr⟩, _⟩
  · rw [hcall] at hop
    exact hready_s c hcs (cr c hcs hop)
  · exact hready_s c hcs hr

theorem CallsReady.step {SCENARIOS} {th : Theory SCENARIOS} {s t : State (FieldAbstractType SCENARIOS)}
    (snd : Sound s.s) (cr : CallsReady s.s) (hstep : Step th s t) : CallsReady t.s := by
  have g := goes_step snd.inv snd.lined snd.front hstep
  have m := g.advances.moves
  have keep_old : ∀ c ∈ t.s.rows, (callOf s.s c).op ≠ "none" → isReady t.s c = true := by
    intro c hc hop
    have hcs := (m.rows c).mp hc
    have hst := snd.inv.ledger.calling c hcs hop
    exact isReady_of_moves m snd.lined hcs (by rw [hst]; decide) (cr c hcs hop)
  have keys : ∀ c, c ∈ Map.keys s.s.rows → c ∈ s.s.rows := by simp
  have called : ∀ c, c ∈ Map.keys s.s.calls → c ∈ s.s.rows := by simp [snd.inv.ledger.calls]
  cases hstep
  case Submit c hc ha =>
    have hc' := keys c hc
    intro d hd hop
    have hds := (m.rows d).mp hd
    by_cases hcond : (s.s.online && isReady { s.s with mailbox := s.s.mailbox ++ [c] } c &&
        hasSlot { s.s with mailbox := s.s.mailbox ++ [c] } c) = true
    · have ht_eq : mailboxProtocol.submit s.s c =
          mailboxProtocol.call { s.s with mailbox := s.s.mailbox ++ [c] } c "consume" true := by
        unfold mailboxProtocol.submit; simp [hcond]
      simp only [Bool.and_eq_true] at hcond
      by_cases hdc : d = c
      · subst hdc
        rw [ht_eq] at hd ⊢
        have hready_reg : isReady { s.s with mailbox := s.s.mailbox ++ [d] } d = true := hcond.1.2
        rw [isReady_iff] at hready_reg ⊢
        intro p hp hup hconv hmw hbef
        have hcm : d ∉ s.s.mailbox := fun hm => (snd.inv.ledger.listed d hm).2 ha
        have hpd : p ≠ d := by
          rintro rfl
          rw [isBefore_iff] at hbef
          obtain ⟨a, b, hab, hpa, hpb⟩ := hbef
          simp only [mailboxProtocol.call] at hab
          have hnd : (s.s.mailbox ++ [p]).Nodup := by
            rw [_root_.List.nodup_append]
            exact ⟨snd.lined.once, by simp, fun x hx y hy hxy => by simp at hy; subst hy; subst hxy; exact hcm hx⟩
          rw [hab, _root_.List.nodup_append] at hnd
          exact hnd.2.2 p hpa p hpb rfl
        have hps : p ∈ s.s.rows := by simp [mailboxProtocol.call] at hp; grind
        have hups : Unsettled (rowOf s.s p) := by
          simp only [rowOf, mailboxProtocol.call, Map.get_put_of_ne _ (Ne.symm hpd)] at hup; exact hup
        exact hready_reg p hps hups hconv hmw hbef
      · rw [ht_eq] at hop
        simp only [callOf, mailboxProtocol.call, Map.get_put_of_ne _ (Ne.symm hdc)] at hop
        exact keep_old d hd hop
    · by_cases hoff : offlineAllowed (commandOf s.s c) = true
      · have ht_eq : mailboxProtocol.submit s.s c =
            { s.s with mailbox := s.s.mailbox ++ [c], rows := Map.put s.s.rows c { NO_ROW with status := "pending" } } := by
          unfold mailboxProtocol.submit; simp [hcond, hoff]
        rw [ht_eq] at hop
        exact keep_old d hd hop
      · have ht_eq : mailboxProtocol.submit s.s c = s.s := by
          unfold mailboxProtocol.submit; simp [hcond, hoff]
        rw [ht_eq] at hd hop ⊢
        exact cr d hd hop
  case Cancel c hc hp =>
    have hc' := keys c hc
    apply CallsReady.dispatch
    · intro d hd hop
      by_cases hdc : d = c
      · subst hdc; simp [callOf, NO_CALL] at hop
      · simp only [callOf, Map.get_put_of_ne _ (Ne.symm hdc)] at hop
        have hds : d ∈ s.s.rows := by grind
        have hr := cr d hds hop
        rw [isReady_iff] at hr ⊢
        intro p hpm hup hconv hmw hbef
        by_cases hpc : p = c
        · subst hpc; simp [rowOf, NO_ROW, Unsettled] at hup
        · have hps : p ∈ s.s.rows := by grind
          have hups : Unsettled (rowOf s.s p) := by
            simpa [rowOf, Map.get_put_of_ne _ (Ne.symm hpc)] using hup
          exact hr p hps hups hconv hmw hbef
    · intro d hd; exact (Map.mem_put _ _ _ _).mpr (Or.inr (snd.inv.ledger.listed d hd).1)
  case Connect =>
    unfold mailboxProtocol.connect
    apply CallsReady.dispatch
    · intro c hc hop
      have hlost := (snd.inv.lost snd.lined).each c ((snd.inv.lost snd.lined).rows c |>.mp hc)
      exact absurd hlost.2.2.1 hop
    · intro c hc
      have hlost := snd.inv.lost snd.lined
      rw [hlost.mailbox] at hc
      exact (hlost.rows c).mpr (snd.inv.ledger.listed c hc).1
  case Disconnect =>
    intro c hc hop
    have hlost := (snd.inv.lost snd.lined).each c ((snd.inv.lost snd.lined).rows c |>.mp hc)
    exact absurd hlost.2.2.1 hop
  case GatewayCrash =>
    intro c hc hop
    have hlost := (lost_of_fold snd.inv snd.lined fun _ _ => Or.inr rfl).each c
      ((lost_of_fold snd.inv snd.lined fun _ _ => Or.inr rfl).rows c |>.mp hc)
    exact absurd hlost.2.2.1 hop
  case GatewayReceives c hc hrep =>
    have hc' := called c hc
    have hhop : (callOf s.s c).op ≠ "none" := fun h0 => hrep (snd.inv.ledger.silent c hc' h0)
    have hconclude : ∀ st : String, st ≠ "pending" → st ≠ "claimed" → st ≠ "unconfirmed" →
        CallsReady (mailboxProtocol.settle s.s c st) := by
      intro st hp1 hp2 hp3
      unfold mailboxProtocol.settle
      apply CallsReady.dispatch
      · intro d hd hop
        by_cases hdc : d = c
        · subst hdc; simp [callOf, NO_CALL] at hop
        · simp only [callOf, Map.get_put_of_ne _ (Ne.symm hdc)] at hop
          have hds : d ∈ s.s.rows := by grind
          have hr := cr d hds hop
          rw [isReady_iff] at hr ⊢
          intro p hpm hup hconv hmw hbef
          by_cases hpc : p = c
          · subst hpc; simp [rowOf, Unsettled] at hup; grind
          · have hps : p ∈ s.s.rows := by grind
            have hups : Unsettled (rowOf s.s p) := by
              simpa [rowOf, Map.get_put_of_ne _ (Ne.symm hpc)] using hup
            exact hr p hps hups hconv hmw hbef
      · intro d hd; exact (Map.mem_put _ _ _ _).mpr (Or.inr (snd.inv.ledger.listed d hd).1)
    have hdrop : CallsReady (forget s.s c) := by
      unfold forget
      apply CallsReady.dispatch
      · intro d hd hop
        by_cases hdc : d = c
        · subst hdc; simp [callOf, NO_CALL] at hop
        · simp only [callOf, Map.get_put_of_ne _ (Ne.symm hdc)] at hop
          have hds : d ∈ s.s.rows := by grind
          have hr := cr d hds hop
          rw [isReady_iff] at hr ⊢
          intro p hpm hup hconv hmw hbef
          by_cases hpc : p = c
          · subst hpc; simp [rowOf, NO_ROW, Unsettled] at hup
          · have hps : p ∈ s.s.rows := by grind
            have hups : Unsettled (rowOf s.s p) := by
              simpa [rowOf, Map.get_put_of_ne _ (Ne.symm hpc)] using hup
            have hbef' := before_select (s := s.s) (q := fun x => decide (x ≠ c)) rfl hbef
            exact hr p hps hups hconv hmw hbef'
      · intro d hd
        exact (Map.mem_put _ _ _ _).mpr (Or.inr (snd.inv.ledger.listed d ((List.mem_select _ _ _).mp hd).1).1)
    unfold receiveReply
    dsimp only
    split
    · exact hconclude "committed" (by decide) (by decide) (by decide)
    split
    · exact hconclude "expired" (by decide) (by decide) (by decide)
    split
    · split
      · exact hconclude "rejected" (by decide) (by decide) (by decide)
      · exact hdrop
    split
    · intro d hd hop
      have hds : d ∈ s.s.rows := by simp only [mailboxProtocol.call, Map.mem_put] at hd; grind
      have hr : isReady s.s d = true := by
        by_cases hdc : d = c
        · subst hdc; exact cr d hds hhop
        · simp only [callOf, mailboxProtocol.call, Map.get_put_of_ne _ (Ne.symm hdc)] at hop
          exact cr d hds hop
      rw [isReady_iff] at hr ⊢
      intro p hp hup hconv hmw hbef
      have hps : p ∈ s.s.rows := by simp only [mailboxProtocol.call, Map.mem_put] at hp; grind
      have hups : Unsettled (rowOf s.s p) := by
        by_cases hpc : p = c
        · subst hpc; exact Or.inr (Or.inl (snd.inv.ledger.calling p hps hhop))
        · simp only [rowOf, mailboxProtocol.call, Map.get_put_of_ne _ (Ne.symm hpc)] at hup; exact hup
      exact hr p hps hups hconv hmw hbef
    · exact hdrop
  case Tick _ =>
    unfold mailboxProtocol.tick
    apply CallsReady.dispatch
    · generalize hag : ({ s.s with rows := Map.mapBy (Map.keys s.s.rows) fun c =>
          let row := Map.get s.s.rows c
          { row with lease := if decide (row.lease > 0) = true then row.lease - 1 else 0 } } : State_) = aged
      have haged_cr : CallsReady aged := by
        intro c hc hop
        have hcs : c ∈ s.s.rows := by subst hag; simpa using hc
        have hr := cr c hcs (by subst hag; exact hop)
        rw [isReady_iff] at hr ⊢
        intro p hp hup hconv hmw hbef
        have hps : p ∈ s.s.rows := by subst hag; simpa using hp
        have hpk : p ∈ Map.keys s.s.rows := by simpa using hps
        have hups : Unsettled (rowOf s.s p) := by
          subst hag; simp [rowOf, Map.get_mapBy _ hpk] at hup; exact hup
        exact hr p hps hups (by subst hag; exact hconv) (by subst hag; exact hmw) (by subst hag; exact hbef)
      have haged_mail : aged.mailbox = s.s.mailbox := by subst hag; rfl
      have haged_rows : ∀ c, c ∈ aged.rows ↔ c ∈ s.s.rows := by subst hag; simp
      refine (foldl_keeps (P := fun acc => CallsReady acc ∧ acc.scenario = aged.scenario ∧
          acc.mailbox = aged.mailbox ∧ (∀ c, c ∈ acc.rows ↔ c ∈ aged.rows) ∧
          (∀ c ∈ aged.rows, Unsettled (rowOf acc c) ↔ Unsettled (rowOf aged c)) ∧
          (∀ c ∈ aged.rows, (callOf acc c).op ≠ "none" → (callOf aged c).op ≠ "none"))
        ?_ ⟨haged_cr, rfl, rfl, fun _ => Iff.rfl, fun _ _ => Iff.rfl, fun _ _ h => h⟩).1
      rintro acc c hc ⟨_, hsc, hm, hdom, hu, hop_sub⟩
      have hcm : c ∈ s.s.mailbox := ((mem_callsInOrder aged c).mp ((List.mem_select _ _ _).mp hc).1).1 |> (haged_mail ▸ ·)
      have hcs : c ∈ s.s.rows := (snd.inv.ledger.listed c hcm).1
      have hck : c ∈ Map.keys s.s.rows := by simpa using hcs
      have hca : c ∈ aged.rows := (haged_rows c).mpr hcs
      have hcop : (callOf aged c).op ≠ "none" := ((mem_callsInOrder aged c).mp ((List.mem_select _ _ _).mp hc).1).2
      have hready_c : isReady aged c = true := haged_cr c hca hcop
      have hcmd := commandOf_same hsc
      have haged_claimed : (rowOf aged c).status = "claimed" := by
        have hst := snd.inv.ledger.calling c hcs (by subst hag; exact hcop)
        subst hag; simp [rowOf, Map.get_mapBy _ hck, hst]
      dsimp only
      split
      · refine ⟨?_, hsc, hm, ?_, ?_, ?_⟩
        · intro d hd hop
          have hda : d ∈ aged.rows := by have := hdom d; simp only [mailboxProtocol.call, mailboxProtocol.abandon] at hd; grind
          have hready_d : isReady aged d = true := by
            by_cases hdc : d = c
            · subst hdc; exact hready_c
            · simp only [callOf, mailboxProtocol.call, mailboxProtocol.abandon, Map.get_put_of_ne _ (Ne.symm hdc)] at hop
              exact haged_cr d hda (hop_sub d hda hop)
          rw [isReady_iff] at hready_d ⊢
          intro p hp hup hconv hmw hbef
          have hpa : p ∈ aged.rows := by have := hdom p; simp only [mailboxProtocol.call, mailboxProtocol.abandon] at hp; grind
          simp only [commandOf, mailboxProtocol.call, mailboxProtocol.abandon, hsc] at hconv hmw
          have hbef' : isBefore aged p d = true := by
            have hm' : (mailboxProtocol.call (mailboxProtocol.abandon acc c) c "reconcile" true).mailbox = aged.mailbox := hm
            rw [← before_same hm']; exact hbef
          have hupa : Unsettled (rowOf aged p) := by
            by_cases hpc : p = c
            · subst hpc; exact Or.inr (Or.inl haged_claimed)
            · simp only [rowOf, mailboxProtocol.call, mailboxProtocol.abandon, Map.get_put_of_ne _ (Ne.symm hpc)] at hup
              exact (hu p hpa).mp hup
          exact hready_d p hpa hupa hconv hmw hbef'
        · intro d; have := hdom d; simp only [mailboxProtocol.call, mailboxProtocol.abandon]; grind
        · intro d hd
          by_cases hdc : d = c
          · subst hdc; simp [rowOf, mailboxProtocol.call, mailboxProtocol.abandon, Unsettled, haged_claimed]
          · simp only [rowOf, mailboxProtocol.call, mailboxProtocol.abandon, Map.get_put_of_ne _ (Ne.symm hdc)]
            exact hu d hd
        · intro d hd hop
          by_cases hdc : d = c
          · subst hdc; exact hcop
          · simp only [callOf, mailboxProtocol.call, mailboxProtocol.abandon, Map.get_put_of_ne _ (Ne.symm hdc)] at hop
            exact hop_sub d hd hop
      · refine ⟨?_, hsc, hm, ?_, ?_, ?_⟩
        · intro d hd hop
          have hda : d ∈ aged.rows := by have := hdom d; simp only [markUnconfirmed, mailboxProtocol.abandon] at hd; grind
          have hdc : d ≠ c := by rintro rfl; simp [callOf, markUnconfirmed, mailboxProtocol.abandon, NO_CALL] at hop
          simp only [callOf, markUnconfirmed, mailboxProtocol.abandon, Map.get_put_of_ne _ (Ne.symm hdc)] at hop
          have hready_d : isReady aged d = true := haged_cr d hda (hop_sub d hda hop)
          rw [isReady_iff] at hready_d ⊢
          intro p hp hup hconv hmw hbef
          have hpa : p ∈ aged.rows := by have := hdom p; simp only [markUnconfirmed, mailboxProtocol.abandon] at hp; grind
          simp only [commandOf, markUnconfirmed, mailboxProtocol.abandon, hsc] at hconv hmw
          have hbef' : isBefore aged p d = true := by
            have hm' : (markUnconfirmed (mailboxProtocol.abandon acc c) c).mailbox = aged.mailbox := hm
            rw [← before_same hm']; exact hbef
          have hupa : Unsettled (rowOf aged p) := by
            by_cases hpc : p = c
            · subst hpc; exact Or.inr (Or.inl haged_claimed)
            · simp only [rowOf, markUnconfirmed, mailboxProtocol.abandon, Map.get_setBy_of_ne _ (Ne.symm hpc)] at hup
              exact (hu p hpa).mp hup
          exact hready_d p hpa hupa hconv hmw hbef'
        · intro d; have := hdom d; simp only [markUnconfirmed, mailboxProtocol.abandon]; grind
        · intro d hd
          by_cases hdc : d = c
          · subst hdc; simp [rowOf, markUnconfirmed, mailboxProtocol.abandon, Map.get_setBy_self, Unsettled, haged_claimed]
          · simp only [rowOf, markUnconfirmed, mailboxProtocol.abandon, Map.get_setBy_of_ne _ (Ne.symm hdc)]
            exact hu d hd
        · intro d hd hop
          by_cases hdc : d = c
          · subst hdc; simp [callOf, markUnconfirmed, mailboxProtocol.abandon, NO_CALL] at hop
          · simp only [callOf, markUnconfirmed, mailboxProtocol.abandon, Map.get_put_of_ne _ (Ne.symm hdc)] at hop
            exact hop_sub d hd hop
    · intro c hc
      generalize hfold : Quint.List.foldl _ _ _ = res at hc ⊢
      have hres : res.mailbox = s.s.mailbox ∧ ∀ x, x ∈ s.s.rows → x ∈ res.rows := by
        rw [← hfold]
        exact foldl_keeps (P := fun acc : State_ => acc.mailbox = s.s.mailbox ∧ ∀ x, x ∈ s.s.rows → x ∈ acc.rows)
          (by
            rintro acc d _ ⟨hm, hdom⟩
            dsimp only
            split
            · exact ⟨hm, fun x hx => by simp only [mailboxProtocol.call, mailboxProtocol.abandon, Map.mem_put]; exact Or.inr (hdom x hx)⟩
            · exact ⟨hm, fun x hx => by simp only [markUnconfirmed, mailboxProtocol.abandon, Map.mem_setBy]; exact Or.inr (hdom x hx)⟩)
          ⟨rfl, fun x hx => by simpa using hx⟩
      rw [hres.1] at hc
      exact hres.2 c (snd.inv.ledger.listed c hc).1
  case HostHandles c hc hop _ =>
    intro d hd hop'
    have hd_old : (callOf s.s d).op ≠ "none" := by
      have hct : (handle s.s c (Map.get s.s.calls c).op (Map.get s.s.rows c).overdue).state.calls = s.s.calls :=
        (told s.s c _ _).calls
      by_cases hdc : d = c
      · subst hdc; exact hop
      · simp only [callOf, Map.get_put_of_ne _ (Ne.symm hdc), hct] at hop'; exact hop'
    exact keep_old d hd hd_old
  case HostHandlesLate m' hm' =>
    intro d hd hop'
    have hct : (handle s.s m'.cmd m'.op m'.overdue).state.calls = s.s.calls := (told s.s m'.cmd m'.op m'.overdue).calls
    exact keep_old d hd (by simpa [callOf, hct] using hop')
  case HostCrash =>
    intro c hc hop
    have hlost := (snd.inv.lost_restart snd.lined).1
    exact absurd (hlost.each c ((hlost.rows c).mp hc)).2.2.1 hop
  case CrashWhileWorking reached _ hw _ hk =>
    have after := snd.inv.work hw
    have i := inner_work s.s
    have g1 := i.goes snd.lined snd.front
    cases reached
    · intro c hc hop
      have i2 : Inner s.s { work s.s with runs := Map.setBy (work s.s).runs (nextEffect s.s).task fun task =>
            { task with starts := task.starts - 1 } } := i.trans (by constructor <;> rfl)
      have back := after.unreached hw hk rfl (snd.inv.engine.steady _).starts.1
      have hlost := (Lost.before i2 (back.lost_restart (i2.goes snd.lined snd.front).advances.lined).1)
      exact absurd (hlost.each c ((hlost.rows c).mp hc)).2.2.1 hop
    · intro c hc hop
      have hlost := (Lost.before i (after.lost_restart g1.advances.lined).1)
      exact absurd (hlost.each c ((hlost.rows c).mp hc)).2.2.1 hop
  case StayOffline =>
    intro d hd hop
    exact keep_old d hd hop
  case Work => exact cr.of_inner (inner_work s.s)
  case TurnFinished r outcome _ _ _ _ => exact cr.of_inner (inner_finish s.s r outcome)
  case EarlyStopTimeout outcome _ _ => exact cr.of_inner (inner_finishAll s.s _ outcome)
  case Retry r _ _ _ => exact cr.of_inner ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
  all_goals exact cr.of_inner ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem reachable_sound_callsReady : ∀ {SCENARIOS} (th : Theory SCENARIOS) s,
    (relationalTransitionSystem SCENARIOS).reachable th s → Sound s.s ∧ CallsReady s.s := by
  refine reachable_induction (fun _ s => Sound s.s ∧ CallsReady s.s) (fun _ _ _ h => ?_) (fun _ s _ _ ih hstep => ?_)
  · cases h with
    | init chosen _ _ _ =>
      refine ⟨Sound.initial, fun c hc hop => ?_⟩
      have hck : c ∈ Map.keys chosen.commands := by simpa [initialState] using hc
      have : callOf (initialState chosen) c = NO_CALL := by
        simp [callOf, initialState, Map.get_mapBy _ hck]
      rw [this] at hop; simp [NO_CALL] at hop
  · exact ⟨ih.1.step hstep, ih.2.step ih.1 hstep⟩

theorem dispatchRespectsOrder_holds : holds% dispatchRespectsOrder := by
  intro _ th s h
  obtain ⟨snd, ho, hc⟩ := reachable_sound_slots th s h
  have cr := (reachable_sound_callsReady th s h).2
  have hgoal : (∀ c ∈ s.s.calls, (callOf s.s c).op ≠ "none" → isReady s.s c = true) ∧
      inFlight s.s true ≤ s.s.scenario.orderedSlots ∧
      inFlight s.s false ≤ s.s.scenario.controlSlots :=
    ⟨fun c hcm hop => cr c ((snd.inv.ledger.calls c).mp hcm) hop,
     snd.lined.slots true ho, snd.lined.slots false hc⟩
  simp [dispatchRespectsOrder]
  exact ⟨⟨hgoal.1, hgoal.2.1⟩, hgoal.2.2⟩

/-- 同一会话里，活跃或结果不明的任务至多一个。 -/
abbrev Blocking (run : Run) : Prop := isActive run = true ∨ run.status = "unknown"

abbrev Serial (s : State_) : Prop :=
  ∀ r₁ ∈ s.runs, ∀ r₂ ∈ s.runs, convOf s r₁ = convOf s r₂ →
    Blocking (runOf s r₁) → Blocking (runOf s r₂) → r₁ = r₂

theorem close_runs (s : State_) (c : String) : (mailboxProtocol.close s c).runs = s.runs := by
  unfold mailboxProtocol.close mailboxProtocol.record; split <;> rfl

theorem Serial.promote {s : State_} (ser : Serial s) (conv : String) : Serial (mailboxProtocol.promote s conv) := by
  unfold mailboxProtocol.promote
  dsimp only
  split
  · exact ser
  case isFalse hnb =>
    simp only [Bool.or_eq_true, decide_eq_true_eq, not_or] at hnb
    have hnotblk : ∀ r ∈ s.runs, convOf s r = conv → ¬ Blocking (runOf s r) := by
      intro r hr hc hb
      apply hnb.1
      simp only [isBlocked, Set.exists_eq_true, Map.mem_keys, Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq]
      exact ⟨r, hr, hc, hb⟩
    generalize hq : Quint.List.select (runsIn s conv) (fun r => decide ((Map.get s.runs r).status = "queued")) = qs at hnb ⊢
    cases qs with
    | nil => simp [Quint.List.length] at hnb
    | cons x xs =>
      have hx : x ∈ x :: xs := by simp
      rw [← hq, List.mem_select] at hx
      have hxc : convOf s x = conv := by
        have := ((List.mem_select _ _ _).mp hx.1).2; simpa using this
      simp only [Quint.List.head, _root_.List.headD_cons]
      intro r₁ hr₁ r₂ hr₂ hconv hb₁ hb₂
      have hspawn_get : ∀ y, runOf (mailboxProtocol.spawn s x) y =
          if y = x then { runOf s x with status := "pending", attempt := (runOf s x).attempt + 1, turnStarted := false, card := "none" }
          else runOf s y := by
        intro y; by_cases hyx : y = x
        · subst hyx; simp [runOf, mailboxProtocol.spawn, Map.get_setBy_self]
        · simp [runOf, mailboxProtocol.spawn, Map.get_setBy_of_ne _ (Ne.symm hyx), hyx]
      have hconv_eq : ∀ y, convOf (mailboxProtocol.spawn s x) y = convOf s y := by
        intro y; change (runOf (mailboxProtocol.spawn s x) y).conv = (runOf s y).conv
        rw [hspawn_get y]; split
        · subst_vars; rfl
        · rfl
      have hx_dom : x ∈ s.runs := by
        by_contra hn
        have hget : Map.get s.runs x = default := by
          rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]
        have hd : (default : Run).status = "" := rfl
        have hq : (Map.get s.runs x).status = "queued" := by simpa using hx.2
        rw [hget, hd] at hq; simp at hq
      have hdom : ∀ y, y ∈ (mailboxProtocol.spawn s x).runs ↔ y ∈ s.runs := by
        intro y; simp only [mailboxProtocol.spawn, Map.mem_setBy]
        exact ⟨fun h => h.elim (fun e => e ▸ hx_dom) id, Or.inr⟩
      rw [hconv_eq, hconv_eq] at hconv
      by_cases h1 : r₁ = x <;> by_cases h2 : r₂ = x
      · exact h1.trans h2.symm
      · subst h1
        rw [hspawn_get r₂, ite_eq_right h2] at hb₂
        exact absurd hb₂ (hnotblk r₂ ((hdom r₂).mp hr₂) (hconv.symm.trans hxc))
      · subst h2
        rw [hspawn_get r₁, ite_eq_right h1] at hb₁
        exact absurd hb₁ (hnotblk r₁ ((hdom r₁).mp hr₁) (hconv.trans hxc))
      · rw [hspawn_get r₁, ite_eq_right h1] at hb₁
        rw [hspawn_get r₂, ite_eq_right h2] at hb₂
        exact ser r₁ ((hdom r₁).mp hr₁) r₂ ((hdom r₂).mp hr₂) hconv hb₁ hb₂

theorem Serial.change_run {s t : State_} (ser : Serial s) {r : String} {run : Run}
    (hruns : t.runs = Map.put s.runs r run)
    (hconv : run.conv = (runOf s r).conv)
    (hblk : Blocking run → r ∈ s.runs ∧ Blocking (runOf s r)) : Serial t := by
  intro r₁ hr₁ r₂ hr₂ hc hb₁ hb₂
  have hget : ∀ y, runOf t y = if y = r then run else runOf s y := by
    intro y; rw [runOf, hruns]; by_cases hyr : y = r
    · subst hyr; simp
    · simp [runOf, Map.get_put_of_ne _ (Ne.symm hyr), hyr]
  have hce : ∀ y, convOf t y = convOf s y := by
    intro y; change (runOf t y).conv = (runOf s y).conv
    rw [hget y]; split
    · subst_vars; exact hconv
    · rfl
  rw [hce, hce] at hc
  by_cases h1 : r₁ = r <;> by_cases h2 : r₂ = r
  · exact h1.trans h2.symm
  · subst h1
    rw [hget r₁, ite_eq_left rfl] at hb₁
    rw [hget r₂, ite_eq_right h2] at hb₂
    have hr₂' : r₂ ∈ s.runs := by rw [hruns] at hr₂; grind
    exact ser r₁ (hblk hb₁).1 r₂ hr₂' hc (hblk hb₁).2 hb₂
  · subst h2
    rw [hget r₁, ite_eq_right h1] at hb₁
    rw [hget r₂, ite_eq_left rfl] at hb₂
    have hr₁' : r₁ ∈ s.runs := by rw [hruns] at hr₁; grind
    exact ser r₁ hr₁' r₂ (hblk hb₂).1 hc hb₁ (hblk hb₂).2
  · rw [hget r₁, ite_eq_right h1] at hb₁
    rw [hget r₂, ite_eq_right h2] at hb₂
    have hr₁' : r₁ ∈ s.runs := by rw [hruns] at hr₁; grind
    have hr₂' : r₂ ∈ s.runs := by rw [hruns] at hr₂; grind
    exact ser r₁ hr₁' r₂ hr₂' hc hb₁ hb₂

theorem Serial.finish {s : State_} (ser : Serial s) {r status : String}
    (hok : (status = "unknown" ∨ isActive { runOf s r with status := status } = true) → r ∈ s.runs ∧ Blocking (runOf s r)) :
    Serial (mailboxProtocol.finish s r status) := by
  apply Serial.promote
  exact ser.change_run (r := r) rfl rfl (fun hb => hok (by
    rcases hb with h1 | h2
    · exact Or.inr h1
    · exact Or.inl h2))

theorem Serial.handle {s : State_} (ser : Serial s) (c op : String) (overdue : Bool) :
    Serial (handle s c op overdue).state := by
  unfold mailboxProtocol.handle
  split
  case isFalse =>
    unfold handleReconcile; split
    · exact ser
    · simpa [Serial, convOf, runOf, close_runs] using ser
  case isTrue =>
    unfold handleConsume; dsimp only
    split
    · exact ser
    split
    · simpa [Serial, convOf, runOf, close_runs] using ser
    split
    · simpa [Serial, convOf, runOf, close_runs] using ser
    split
    · exact ser
    split
    · exact ser
    split
    case isTrue =>
      split
      case isTrue =>
        have hser_q : Serial { s with
            runs := Map.put s.runs (commandOf s c).task { NO_RUN with conv := (commandOf s c).conv, status := "queued" },
            runOrder := s.runOrder ++ [(commandOf s c).task] } := by
          intro r₁ hr₁ r₂ hr₂ hc hb₁ hb₂
          have hnbq : ¬ Blocking { NO_RUN with conv := (commandOf s c).conv, status := "queued" } := by
            simp [Blocking, isActive]
          have h1 : r₁ ≠ (commandOf s c).task := by rintro rfl; simp [runOf] at hb₁; exact hnbq hb₁
          have h2 : r₂ ≠ (commandOf s c).task := by rintro rfl; simp [runOf] at hb₂; exact hnbq hb₂
          have hr₁' : r₁ ∈ s.runs := by grind
          have hr₂' : r₂ ∈ s.runs := by grind
          simp only [runOf, convOf, Map.get_put_of_ne _ (Ne.symm h1), Map.get_put_of_ne _ (Ne.symm h2)] at hc hb₁ hb₂
          exact ser r₁ hr₁' r₂ hr₂' hc hb₁ hb₂
        exact hser_q.promote (commandOf s c).conv
      case isFalse => exact ser
    split
    case isTrue =>
      unfold stopRun; dsimp only
      split; · exact ser
      split
      · exact ser.finish (by simp [isActive])
      · case isFalse hguard _ =>
        have hg := (stop_guard (runOf s (commandOf s c).task) (commandOf s c).conv).mp hguard
        have hdom : (commandOf s c).task ∈ s.runs := by
          by_contra hn
          have : Map.get s.runs (commandOf s c).task = default := by
            rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]
          have hd : (default : Run).status = "" := rfl
          grind
        have hact : isActive (runOf s (commandOf s c).task) = true := by grind
        exact ser.change_run (r := (commandOf s c).task) rfl rfl (fun _ => ⟨hdom, Or.inl hact⟩)
    split
    case isTrue =>
      rename_i ho
      simp only [Bool.and_eq_true, decide_eq_true_eq] at ho
      have hdom : (commandOf s c).task ∈ s.runs := by
        by_contra hn
        have : Map.get s.runs (commandOf s c).task = default := by
          rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]
        have hd : (default : Run).card = "" := rfl
        rw [this, hd] at ho; simp at ho
      exact ser.change_run (r := (commandOf s c).task) (run := { runOf s (commandOf s c).task with card := "accepted" })
        (by simp [commit, mailboxProtocol.record, Map.setBy]) rfl
        (fun hb => ⟨hdom, by simpa [Blocking, isActive] using hb⟩)
    case isFalse => exact ser

theorem Serial.work {s : State_} (ser : Serial s) (inv : Inv s) (hw : Quint.List.length s.effects > 0) :
    Serial (work s) := by
  have he := nextEffect_mem hw
  unfold mailboxProtocol.work
  generalize nextEffect s = e at he
  obtain ⟨kind, r⟩ := e
  have steady := inv.engine.steady r
  dsimp only
  split
  case isTrue hk =>
    obtain rfl : kind = "start" := by simpa using hk
    have hp := steady.start he
    have hdom : r ∈ s.runs := by
      by_contra hn
      have : Map.get s.runs r = default := by rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]
      have hd : (default : Run).status = "" := rfl
      simp [runOf] at hp; rw [this, hd] at hp; simp at hp
    exact ser.change_run (r := r) rfl rfl (fun _ => ⟨hdom, Or.inl (by simp [isActive, hp])⟩)
  split
  case isTrue hk =>
    obtain rfl : kind = "respond" := by simpa using hk
    have hacc := steady.respond he
    have hwait := (steady.card (Or.inr hacc)).1
    have hdom : r ∈ s.runs := by
      by_contra hn
      have : Map.get s.runs r = default := by rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]
      have hd : (default : Run).status = "" := rfl
      simp [runOf] at hwait; rw [this, hd] at hwait; simp at hwait
    exact ser.change_run (r := r) (run := { runOf s r with card := "sent" })
      (by simp [sendDecision, Map.setBy]) rfl (fun _ => ⟨hdom, Or.inl (by simp [isActive, hwait])⟩)
  case isFalse => exact ser

theorem Serial.restart {s : State_} (ser : Serial s) : Serial (restartHost s) := by
  unfold restartHost
  have hser_down : Serial { loseConnection s with late := Set.ofList [] } := by
    have hr : (loseConnection s).runs = s.runs :=
      foldl_keeps (P := fun acc : State_ => acc.runs = s.runs) (by intro acc c _ h; exact h) rfl
    simpa [Serial, convOf, runOf, hr] using ser
  refine (foldl_keeps (P := fun acc => Serial acc ∧
      ∀ r ∈ Quint.List.select s.runOrder (fun r => isActive (Map.get s.runs r) && decide ((Map.get s.runs r).status ≠ "pending")),
        r ∈ acc.runs ∧ (runOf acc r = runOf s r ∨ (runOf acc r).status = "unknown"))
    ?_ ⟨hser_down, fun r hr => ?_⟩).1
  · rintro acc r hr ⟨ih, hrel⟩
    have ⟨hdom, hst⟩ := hrel r hr
    have hact_s : isActive (runOf s r) = true := by
      have := ((List.mem_select _ _ _).mp hr).2; simp at this; exact this.1
    have hblk : Blocking (runOf acc r) := by
      rcases hst with heq | hunk
      · left; rw [heq]; exact hact_s
      · right; exact hunk
    refine ⟨ih.finish (fun _ => ⟨hdom, hblk⟩), fun x hx => ?_⟩
    have ⟨hxdom, hxst⟩ := hrel x hx
    have hx_nq : (runOf acc x).status ≠ "queued" := by
      rcases hxst with heq | hunk
      · rw [heq]; have := ((List.mem_select _ _ _).mp hx).2; simp [isActive] at this; grind
      · rw [hunk]; decide
    have hfr := finish_run acc r "unknown" x (Or.inr hx_nq) (by decide)
    have hdom' : ∀ y, y ∈ (mailboxProtocol.finish acc r "unknown").runs ↔ y ∈ acc.runs := by
      intro y; unfold mailboxProtocol.finish; dsimp only
      generalize hmid : { acc with
        runs := Map.put acc.runs r
          { attempt := (Map.get acc.runs r).attempt,
            card := if Set.mem (Map.get acc.runs r).card (Set.ofList ["open", "accepted"]) = true then "void" else (Map.get acc.runs r).card,
            conv := (Map.get acc.runs r).conv,
            starts := (Map.get acc.runs r).starts,
            status := "unknown",
            turnStarted := false },
        effects := Quint.List.select acc.effects fun e => decide (e.task ≠ r) } = mid
      have hmid_dom : ∀ z, z ∈ mid.runs ↔ z ∈ acc.runs := by
        intro z; rw [← hmid]; simp only [Map.mem_put]
        exact ⟨fun h' => h'.elim (fun e => e ▸ hdom) id, Or.inr⟩
      rcases promote_cases mid (convOf acc r) with h | ⟨q, hq, h⟩
      · rw [h]; exact hmid_dom y
      · have hq_dom : q ∈ acc.runs := by
          apply (hmid_dom q).mp
          by_contra hn
          have hget : Map.get mid.runs q = default := by
            rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]
          have hd : (default : Run).status = "" := rfl
          simp only [runOf] at hq; rw [hget, hd] at hq; simp at hq
        rw [h]; simp only [mailboxProtocol.spawn, Map.mem_setBy, hmid_dom]
        exact ⟨fun h' => h'.elim (fun e => e ▸ hq_dom) id, Or.inr⟩
    refine ⟨(hdom' x).mpr hxdom, ?_⟩
    by_cases hxr : x = r
    · subst hxr; right; exact (hfr.2 rfl).1
    · rw [hfr.1 hxr]; exact hxst
  · have hact_s : isActive (runOf s r) = true := by
      have := ((List.mem_select _ _ _).mp hr).2; simp at this; exact this.1
    have hdom_s : r ∈ s.runs := by
      by_contra hn
      have : Map.get s.runs r = default := by rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]
      have hd : (default : Run).status = "" := rfl
      simp [runOf, isActive] at hact_s; rw [this, hd] at hact_s; simp at hact_s
    have hr' : (loseConnection s).runs = s.runs :=
      foldl_keeps (P := fun acc : State_ => acc.runs = s.runs) (by intro acc c _ h; exact h) rfl
    exact ⟨by simpa [hr'] using hdom_s, Or.inl (by simp [runOf, hr'])⟩

theorem reachable_inv_serial : ∀ {SCENARIOS} (th : Theory SCENARIOS) s,
    (relationalTransitionSystem SCENARIOS).reachable th s → Inv s.s ∧ Serial s.s := by
  refine reachable_induction (fun _ s => Inv s.s ∧ Serial s.s) (fun _ _ _ h => ?_) (fun _ s _ _ ih hstep => ?_)
  · cases h with
    | init chosen _ _ _ =>
      refine ⟨Inv.initial, fun r₁ hr₁ _ _ _ hb₁ _ => ?_⟩
      have hrk : r₁ ∈ Set.exclude (Set.map (Map.keys chosen.commands) fun c => (Map.get chosen.commands c).task) (Set.ofList [""]) := by
        simpa [initialState] using hr₁
      have : runOf (initialState chosen) r₁ = NO_RUN := by
        simp [runOf, initialState, Map.get_mapBy _ hrk]
      rw [this] at hb₁; simp [Blocking, isActive, NO_RUN] at hb₁
  · refine ⟨ih.1.step hstep, ?_⟩
    have inv := ih.1
    have ser := ih.2
    have hruns_dispatch : ∀ u : State_, (dispatchReady u).runs = u.runs := by
      intro u; unfold dispatchReady; split
      · rfl
      · exact foldl_keeps (P := fun acc : State_ => acc.runs = u.runs)
          (by intro acc c _ h; dsimp only; split <;> simpa [mailboxProtocol.call] using h) rfl
    have hruns_lose : ∀ u : State_, (loseConnection u).runs = u.runs := by
      intro u
      exact foldl_keeps (P := fun acc : State_ => acc.runs = u.runs) (by intro acc c _ h; exact h) rfl
    cases hstep
    case Submit =>
      unfold mailboxProtocol.submit; dsimp only; split
      · exact ser
      · split
        · exact ser
        · exact ser
    case Resend => exact ser
    case Cancel =>
      simpa [Serial, convOf, runOf, mailboxProtocol.settle, hruns_dispatch] using ser
    case Connect =>
      simpa [Serial, convOf, runOf, mailboxProtocol.connect, hruns_dispatch, hruns_lose] using ser
    case Disconnect =>
      simpa [Serial, convOf, runOf, hruns_lose] using ser
    case GatewayCrash =>
      have hr' : (goOffline (Quint.List.foldl (callsInOrder s.s) s.s fun acc c => mailboxProtocol.abandon acc c)).runs = s.s.runs :=
        foldl_keeps (P := fun acc : State_ => acc.runs = s.s.runs) (by intro acc c _ h; exact h) rfl
      simpa [Serial, convOf, runOf, hr'] using ser
    case StayOffline => exact ser
    case HostHandles c _ _ _ => exact ser.handle c _ _
    case HostHandlesLate m _ => exact ser.handle m.cmd m.op m.overdue
    case GatewayReceives c _ _ =>
      unfold receiveReply; dsimp only
      split
      · simpa [Serial, convOf, runOf, mailboxProtocol.settle, hruns_dispatch] using ser
      split
      · simpa [Serial, convOf, runOf, mailboxProtocol.settle, hruns_dispatch] using ser
      split
      · split
        · simpa [Serial, convOf, runOf, mailboxProtocol.settle, hruns_dispatch] using ser
        · simpa [Serial, convOf, runOf, forget, hruns_dispatch] using ser
      split
      · exact ser
      · simpa [Serial, convOf, runOf, forget, hruns_dispatch] using ser
    case Tick =>
      have hr' : (tick s.s).runs = s.s.runs := by
        unfold mailboxProtocol.tick
        rw [hruns_dispatch]
        exact foldl_keeps (P := fun acc : State_ => acc.runs = s.s.runs)
          (by intro acc c _ h; dsimp only; split <;> simpa [markUnconfirmed, mailboxProtocol.abandon, mailboxProtocol.call] using h) rfl
      simpa [Serial, convOf, runOf, hr'] using ser
    case Work hw _ => exact ser.work inv hw
    case HostCrash => exact ser.restart
    case CrashWhileWorking reached _ hw _ hkind =>
      have ser1 := ser.work inv hw
      split
      · exact ser1.restart
      · have htask_work : (nextEffect s.s).task ∈ (work s.s).runs := by
          have he : { kind := "start", task := (nextEffect s.s).task } ∈ s.s.effects := by
            have hm := nextEffect_mem hw
            cases hne : nextEffect s.s with
            | mk k t => rw [hne] at hkind hm; dsimp only at hkind; subst hkind; exact hm
          have hp := (inv.engine.steady (nextEffect s.s).task).start he
          unfold mailboxProtocol.work startTurn; simp [hkind, hp]
        have ser2 : Serial { work s.s with runs := Map.setBy (work s.s).runs (nextEffect s.s).task fun task =>
            { task with starts := task.starts - 1 } } := by
          intro r₁ hr₁ r₂ hr₂ hc hb₁ hb₂
          have hdom : ∀ y, y ∈ Map.setBy (work s.s).runs (nextEffect s.s).task (fun task => { task with starts := task.starts - 1 }) ↔
              y ∈ (work s.s).runs := by
            intro y; simp only [Map.mem_setBy]
            exact ⟨fun h => h.elim (fun e => e ▸ htask_work) id, Or.inr⟩
          have hst_eq : ∀ y, (Map.get (Map.setBy (work s.s).runs (nextEffect s.s).task
              (fun task => { task with starts := task.starts - 1 })) y).status = (runOf (work s.s) y).status ∧
              (Map.get (Map.setBy (work s.s).runs (nextEffect s.s).task
              (fun task => { task with starts := task.starts - 1 })) y).conv = (runOf (work s.s) y).conv := by
            intro y; by_cases hy : y = (nextEffect s.s).task
            · subst hy; simp [runOf, Map.get_setBy_self]
            · simp [runOf, Map.get_setBy_of_ne _ (Ne.symm hy)]
          exact ser1 r₁ ((hdom r₁).mp hr₁) r₂ ((hdom r₂).mp hr₂)
            (by simpa [convOf, (hst_eq r₁).2, (hst_eq r₂).2] using hc)
            (by simpa [Blocking, isActive, runOf, (hst_eq r₁).1] using hb₁)
            (by simpa [Blocking, isActive, runOf, (hst_eq r₂).1] using hb₂)
        exact ser2.restart
    case TurnStarted r hr hs _ =>
      have hr' : r ∈ s.s.runs := by simpa using hr
      have hact : isActive (runOf s.s r) = true := by simp [isActive] at hs ⊢; grind
      exact ser.change_run (r := r) rfl rfl (fun _ => ⟨hr', Or.inl hact⟩)
    case AskApproval r hr hs _ _ _ _ _ =>
      have hr' : r ∈ s.s.runs := by simpa using hr
      have hact : isActive (runOf s.s r) = true := by simp [isActive, hs]
      exact ser.change_run (r := r) rfl rfl (fun _ => ⟨hr', Or.inl hact⟩)
    case TurnFinished r outcome _ hout _ _ =>
      exact ser.finish (by
        simp at hout
        rintro (h | h)
        · grind
        · simp [isActive] at h; grind)
    case EarlyStopTimeout outcome hout _ =>
      refine (foldl_keeps (P := fun acc => Serial acc ∧
          ∀ r ∈ Quint.List.select s.s.runOrder (fun r => decide ((Map.get s.s.runs r).status = "cancelling") && !((Map.get s.s.runs r).turnStarted)),
            r ∈ acc.runs ∧ ((runOf acc r).status = "cancelling" ∨ (runOf acc r).status = outcome))
        ?_ ⟨ser, fun r hr => ?_⟩).1
      · rintro acc r hr ⟨ih', hrel⟩
        have ⟨hdom, hst⟩ := hrel r hr
        have hok : (outcome = "unknown" ∨ isActive { runOf acc r with status := outcome } = true) →
            r ∈ acc.runs ∧ Blocking (runOf acc r) := by
          intro ho
          have hno : outcome = "unknown" := by
            simp at hout
            rcases hout with rfl | rfl
            · simp [isActive] at ho
            · rfl
          subst hno
          refine ⟨hdom, ?_⟩
          rcases hst with h1 | h2
          · left; simp [isActive, h1]
          · right; exact h2
        refine ⟨ih'.finish hok, fun x hx => ?_⟩
        have ⟨hxdom, hxst⟩ := hrel x hx
        have hx_nq : (runOf acc x).status ≠ "queued" := by
          simp at hout; rcases hxst with h1 | h2 <;> grind
        have hfr := finish_run acc r outcome x (Or.inr hx_nq) (by simp at hout; grind)
        have hdom' : ∀ y, y ∈ (mailboxProtocol.finish acc r outcome).runs ↔ y ∈ acc.runs := by
          intro y; unfold mailboxProtocol.finish; dsimp only
          generalize hmid : { acc with
            runs := Map.put acc.runs r
              { attempt := (Map.get acc.runs r).attempt,
                card := if Set.mem (Map.get acc.runs r).card (Set.ofList ["open", "accepted"]) = true then "void" else (Map.get acc.runs r).card,
                conv := (Map.get acc.runs r).conv,
                starts := (Map.get acc.runs r).starts,
                status := outcome,
                turnStarted := false },
            effects := Quint.List.select acc.effects fun e => decide (e.task ≠ r) } = mid
          have hmid_dom : ∀ z, z ∈ mid.runs ↔ z ∈ acc.runs := by
            intro z; rw [← hmid]; simp only [Map.mem_put]
            exact ⟨fun h' => h'.elim (fun e => e ▸ hdom) id, Or.inr⟩
          rcases promote_cases mid (convOf acc r) with h | ⟨q, hq, h⟩
          · rw [h]; exact hmid_dom y
          · have hq_dom : q ∈ acc.runs := by
              apply (hmid_dom q).mp
              by_contra hn
              have hget : Map.get mid.runs q = default := by
                rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]
              have hd : (default : Run).status = "" := rfl
              simp only [runOf] at hq; rw [hget, hd] at hq; simp at hq
            rw [h]; simp only [mailboxProtocol.spawn, Map.mem_setBy, hmid_dom]
            exact ⟨fun h' => h'.elim (fun e => e ▸ hq_dom) id, Or.inr⟩
        refine ⟨(hdom' x).mpr hxdom, ?_⟩
        by_cases hxr : x = r
        · subst hxr; right; exact (hfr.2 rfl).1
        · rw [hfr.1 hxr]; exact hxst
      · have hcanc : (runOf s.s r).status = "cancelling" := by
          have := ((List.mem_select _ _ _).mp hr).2; simp at this; exact this.1
        have hdom_s : r ∈ s.s.runs := by
          by_contra hn
          have : Map.get s.s.runs r = default := by rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]
          have hd : (default : Run).status = "" := rfl
          simp [runOf] at hcanc; rw [this, hd] at hcanc; simp at hcanc
        exact ⟨hdom_s, Or.inl hcanc⟩
    case Retry r hr hunk _ =>
      have hr' : r ∈ s.s.runs := by simpa using hr
      exact ser.change_run (r := r)
        (run := { runOf s.s r with status := "pending", attempt := (runOf s.s r).attempt + 1, turnStarted := false, card := "none" })
        (by simp [mailboxProtocol.spawn, Map.setBy, runOf]) rfl
        (fun _ => ⟨hr', Or.inr (by simpa [runOf] using hunk)⟩)

theorem conversationIsSerial_holds : holds% conversationIsSerial := by
  intro _ th s h
  have ser := (reachable_inv_serial th s h).2
  have hgoal : ∀ conv ∈ s.s.convs,
      let here := Set.filter (Map.keys s.s.runs) fun r => decide (convOf s.s r = conv)
      let active := Set.filter here fun r => isActive (Map.get s.s.runs r)
      Set.size active ≤ 1 ∧
        ((∃ r ∈ here, (Map.get s.s.runs r).status = "unknown") → active = Set.ofList []) := by
    intro conv _
    intro here active
    have hmem_act : ∀ r, r ∈ active ↔ r ∈ s.s.runs ∧ convOf s.s r = conv ∧ isActive (runOf s.s r) = true := by
      intro r; simp [active, here, runOf, and_assoc]
    constructor
    · by_cases hex : ∃ r0, r0 ∈ active
      · obtain ⟨r0, hr0⟩ := hex
        have h1 := (hmem_act r0).mp hr0
        have hle : Set.size active ≤ Set.size (Set.ofList [r0]) := by
          apply Set.size_le_of_subseteq
          intro r hr
          have h2 := (hmem_act r).mp hr
          have heq : r = r0 := ser r h2.1 r0 h1.1 (h2.2.1.trans h1.2.1.symm) (Or.inl h2.2.2) (Or.inl h1.2.2)
          subst heq; simp
        have hsz1 : Set.size (Set.ofList [r0]) = 1 := by rw [Set.size_ofList (by simp)]; rfl
        omega
      · have hle : Set.size active ≤ Set.size (Set.ofList ([] : _root_.List String)) := by
          apply Set.size_le_of_subseteq
          intro r hr; exact absurd ⟨r, hr⟩ hex
        have hsz0 : Set.size (Set.ofList ([] : _root_.List String)) = 0 := by rw [Set.size_ofList (by simp)]; rfl
        omega
    · intro hunk
      obtain ⟨r1, hr1h, hr1u⟩ := hunk
      have hr1 : r1 ∈ s.s.runs ∧ convOf s.s r1 = conv := by simpa [here] using hr1h
      apply Std.ExtTreeSet.ext_get?
      intro k
      have hna : k ∉ active := by
        intro hka
        have hk := (hmem_act k).mp hka
        have heq : k = r1 := ser k hk.1 r1 hr1.1 (hk.2.1.trans hr1.2.symm) (Or.inl hk.2.2) (Or.inr hr1u)
        subst heq
        have := hk.2.2; simp [runOf, isActive, hr1u] at this
      have hg1 : active.get? k = none := by
        cases hg : active.get? k with
        | none => rfl
        | some _ => exact absurd (Std.ExtTreeSet.mem_iff_isSome_get?.mpr (by simp [hg])) hna
      have hg2 : (Set.ofList ([] : _root_.List String)).get? k = none := by
        cases hg : (Set.ofList ([] : _root_.List String)).get? k with
        | none => rfl
        | some _ =>
          have : k ∈ Set.ofList ([] : _root_.List String) := Std.ExtTreeSet.mem_iff_isSome_get?.mpr (by simp [hg])
          simp at this
      rw [hg1, hg2]
  simp [conversationIsSerial]
  intro conv hconv
  have ⟨h1, h2⟩ := hgoal conv hconv
  exact ⟨h1, fun r hr hrc hru => h2 ⟨r, by simp; exact ⟨hr, hrc⟩, hru⟩⟩

-- 这两条不是 Quint 的不变量，`quint verify` 不会替我们检查，所以在这里确认它们没有借助别的公理。
/-- info: 'mailboxProtocol.every_command_settles' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms every_command_settles

/-- info: 'mailboxProtocol.submitted_stop_takes_effect' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms submitted_stop_takes_effect
