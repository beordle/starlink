import Quint

/-! `specs/recovery.qnt` 的任意规模安全证明：对任意场景集合、任意指令数、任意任务数、
任意次备份/恢复/重连/确认和任意步数成立。 -/

quint_module "../recovery.qnt" (main := recoveryProtocol)
  (invariants := [rerunsOnlyWhenConfirmed, settledOutcomeIsTrue, stopIsNotDefied, heldQueueWaits])

#gen_steps

open Quint

abbrev rowOf (s : State_) (c : String) : Row := Map.get s.rows c
abbrev callOf (s : State_) (c : String) : Call := Map.get s.calls c
abbrev receiptOf (h : Host) (c : String) : String := Map.get h.receipts c
abbrev runOf (h : Host) (r : String) : String := Map.get h.runs r

abbrev Submits (s : State_) (c r : String) : Prop :=
  c ∈ s.rows ∧ (commandOf s c).kind = "submit" ∧ (commandOf s c).task = r

abbrev HeldQueue (h : Host) : Prop :=
  (∃ r ∈ h.runs, runOf h r = "queued") →
    heldRuns h ≠ Set.ofList [] ∨ ∃ r ∈ h.runs, isActive (runOf h r) = true

abbrev ReceiptKind (v : String) : Prop :=
  v = "none" ∨ v = "committed" ∨ v = "closed" ∨ v = "indeterminate"

structure BackupOk (sc : Scenario) (rows : Map String Row) (runs : Map String String) (perf : Set String) (b : Host) : Prop where
  dom_receipts : ∀ c, c ∈ b.receipts ↔ c ∈ rows
  dom_runs : ∀ r, r ∈ b.runs ↔ r ∈ runs
  order_dom : ∀ r ∈ b.runOrder, r ∈ b.runs
  receipt_kind : ∀ c ∈ rows, ReceiptKind (receiptOf b c)
  committed : ∀ c ∈ rows, receiptOf b c = "committed" → c ∈ perf
  born : ∀ r ∈ b.runs, runOf b r ≠ "none" →
    r ∈ b.runOrder ∧ ∃ c ∈ rows, (Map.get sc.commands c).kind = "submit" ∧ (Map.get sc.commands c).task = r ∧ c ∈ perf

structure Inv (s : State_) : Prop where
  uniq_submit : ∀ p q r, Submits s p r → Submits s q r → p = q
  cmd_valid : ∀ c ∈ s.rows,
    (commandOf s c).kind = "create" ∨ (commandOf s c).kind = "submit" ∨ (commandOf s c).kind = "stop"
  submit_task : ∀ c ∈ s.rows, (commandOf s c).kind = "submit" → (commandOf s c).task ∈ s.host.runs
  log_eq : s.host.log = s.logs ∧ 1 ≤ s.logs
  dom_calls : ∀ c, c ∈ s.calls ↔ c ∈ s.rows
  dom_receipts : ∀ c, c ∈ s.host.receipts ↔ c ∈ s.rows
  dom_starts : ∀ r, r ∈ s.starts ↔ r ∈ s.host.runs
  dom_confirms : ∀ r, r ∈ s.confirms ↔ r ∈ s.host.runs
  late_dom : ∀ m ∈ s.late, m.cmd ∈ s.rows
  mailbox_dom : ∀ c ∈ s.mailbox, c ∈ s.rows
  order_dom : ∀ r ∈ s.host.runOrder, r ∈ s.host.runs
  receipt_kind : ∀ c ∈ s.rows, ReceiptKind (receiptOf s.host c)
  dispatched_bounds : ∀ c ∈ s.rows, 0 ≤ (rowOf s c).dispatched ∧ (rowOf s c).dispatched ≤ s.host.log
  unseen : ∀ c ∈ s.rows,
    ((rowOf s c).status = "absent" ∨ (rowOf s c).status = "pending" ∨ (rowOf s c).status = "cancelled") →
      (rowOf s c).dispatched = 0 ∧ (callOf s c).op = "none" ∧ (∀ m ∈ s.late, m.cmd ≠ c) ∧ c ∉ s.performed
  calling : ∀ c ∈ s.rows, (callOf s c).op ≠ "none" →
    (rowOf s c).status = "claimed" ∧ 0 < (rowOf s c).dispatched
  late_dispatched : ∀ m ∈ s.late, 0 < (rowOf s m.cmd).dispatched
  late_none : ∀ m ∈ s.late, receiptOf s.host m.cmd = "none"
  silent : ∀ c ∈ s.rows, (callOf s c).op = "none" → (callOf s c).reply = ""
  reply_sound : ∀ c ∈ s.rows,
    (callOf s c).reply = "" ∨
    ((callOf s c).reply = "committed" ∧ c ∈ s.performed) ∨
    (((callOf s c).reply = "expired" ∨ (callOf s c).reply = "rejected") ∧
      c ∉ s.performed ∧ (rowOf s c).dispatched = s.host.log ∧ receiptOf s.host c = "closed") ∨
    (callOf s c).reply = "indeterminate" ∨
    (callOf s c).reply = "closed"
  settled_sound : ∀ c ∈ s.rows,
    ((rowOf s c).status = "committed" → c ∈ s.performed) ∧
    (((rowOf s c).status = "expired" ∨ (rowOf s c).status = "rejected" ∨ (rowOf s c).status = "cancelled") →
      c ∉ s.performed ∧ (callOf s c).op = "none" ∧ ∀ m ∈ s.late, m.cmd ≠ c)
  performed_hist : ∀ c ∈ s.rows, c ∈ s.performed →
    0 < (rowOf s c).dispatched ∧ (receiptOf s.host c = "committed" ∨ (rowOf s c).dispatched < s.host.log)
  host_committed : ∀ c ∈ s.rows, receiptOf s.host c = "committed" → c ∈ s.performed
  host_born : ∀ r ∈ s.host.runs, runOf s.host r ≠ "none" →
    r ∈ s.host.runOrder ∧ ∃ c, Submits s c r ∧ c ∈ s.performed
  starts_born : ∀ r ∈ s.host.runs, 0 < Map.get s.starts r →
    ∃ c, Submits s c r ∧ c ∈ s.performed
  counts_nonneg : ∀ r ∈ s.host.runs, 0 ≤ Map.get s.starts r ∧ 0 ≤ Map.get s.confirms r
  starts_le : ∀ r ∈ s.host.runs, Map.get s.starts r ≤ 1 + Map.get s.confirms r
  runnable_budget : ∀ r ∈ s.host.runs, (runOf s.host r = "queued" ∨ runOf s.host r = "pending") →
    Map.get s.starts r ≤ Map.get s.confirms r
  unconfirmed_current : ∀ r ∈ s.host.runs,
    (runOf s.host r = "queued" ∨ runOf s.host r = "pending" ∨ runOf s.host r = "running") →
    Map.get s.confirms r = 0 →
    ∃ p, Submits s p r ∧ (rowOf s p).dispatched = s.host.log
  backups_ok : ∀ b ∈ s.backups, BackupOk s.scenario s.rows s.host.runs s.performed b
  held_queue : HeldQueue s.host
  no_defied : s.defied = Set.ofList []

theorem BackupOk.mono {sc : Scenario} {rows rows' : Map String Row} {runs runs' : Map String String}
    {perf perf' : Set String} {b : Host} (hb : BackupOk sc rows runs perf b)
    (hr : ∀ c, c ∈ rows' ↔ c ∈ rows)
    (hru : ∀ r, r ∈ runs' ↔ r ∈ runs)
    (hp : ∀ c, c ∈ perf → c ∈ perf') :
    BackupOk sc rows' runs' perf' b :=
  ⟨fun c => (hb.dom_receipts c).trans (hr c).symm,
   fun r => (hb.dom_runs r).trans (hru r).symm,
   hb.order_dom,
   fun c hc => hb.receipt_kind c ((hr c).mp hc),
   fun c hc hcm => hp c (hb.committed c ((hr c).mp hc) hcm),
   fun r hrb hne => by
     obtain ⟨ho, c, hc, hk, ht, hcp⟩ := hb.born r hrb hne
     exact ⟨ho, c, (hr c).mpr hc, hk, ht, hp c hcp⟩⟩

@[grind =] theorem isActive_iff (st : String) :
    isActive st = true ↔ st = "pending" ∨ st = "running" ∨ st = "stopping" := by
  simp [isActive]

@[grind =] theorem isHeld_iff (st : String) :
    isHeld st = true ↔ st = "heldQueued" ∨ st = "heldAttempt" := by
  simp [isHeld]

theorem foldl_keeps {α σ} {P : σ → Prop} {l : _root_.List α} {f : σ → α → σ} {init : σ}
    (h : ∀ acc, ∀ x ∈ l, P acc → P (f acc x)) (h0 : P init) : P (Quint.List.foldl l init f) := by
  induction l generalizing init with
  | nil => exact h0
  | cons x l ih => exact ih (fun acc y hy => h acc y (by simp [hy])) (h _ x (by simp) h0)

theorem promote_cases (h : Host) :
    (promote h = h ∧ (heldRuns h ≠ Set.ofList [] ∨ (∃ r ∈ h.runs, isActive (runOf h r) = true) ∨
      ∀ r ∈ h.runOrder, runOf h r ≠ "queued")) ∨
    ∃ r ∈ h.runOrder, runOf h r = "queued" ∧ promote h = { h with runs := Map.put h.runs r "pending" } := by
  unfold promote
  dsimp only
  split
  case isTrue hc =>
    left
    refine ⟨rfl, ?_⟩
    simp only [Bool.or_eq_true, decide_eq_true_eq, Set.exists_eq_true, Map.mem_keys] at hc
    rcases hc with (h1 | h2) | h3
    · exact Or.inl h1
    · right; right
      intro r hr hq
      have hmem : r ∈ Quint.List.select h.runOrder (fun r => decide (Map.get h.runs r = "queued")) := by
        simp [List.mem_select, hr, hq]
      generalize hsel : Quint.List.select h.runOrder (fun r => decide (Map.get h.runs r = "queued")) = qs at h2 hmem
      cases qs with
      | nil => simp at hmem
      | cons y ys =>
        have hlen : Quint.List.length (y :: ys) = ((y :: ys).length : Int) := rfl
        rw [hlen] at h2; simp only [_root_.List.length_cons] at h2; omega
    · exact Or.inr (Or.inl h3)
  case isFalse hc =>
    right
    simp only [Bool.or_eq_true, decide_eq_true_eq, Set.exists_eq_true, Map.mem_keys, not_or] at hc
    generalize hsel : Quint.List.select h.runOrder (fun r => decide (Map.get h.runs r = "queued")) = qs at hc
    cases qs with
    | nil => simp [Quint.List.length] at hc
    | cons x xs =>
      have hx : x ∈ x :: xs := by simp
      rw [← hsel, List.mem_select] at hx
      simp only [decide_eq_true_eq] at hx
      refine ⟨x, hx.1, hx.2, ?_⟩
      simp [Quint.List.head]

theorem promote_heldQueue (h : Host)
    (hdom : ∀ r ∈ h.runOrder, r ∈ h.runs)
    (hord : ∀ r ∈ h.runs, runOf h r = "queued" → r ∈ h.runOrder) :
    HeldQueue (promote h) := by
  rcases promote_cases h with ⟨heq, hwhy⟩ | ⟨r, hro, _, heq⟩
  · rw [heq]
    rintro ⟨r, hr, hq⟩
    rcases hwhy with h1 | h2 | h3
    · exact Or.inl h1
    · exact Or.inr h2
    · exact absurd hq (h3 r (hord r hr hq))
  · rw [heq]
    intro _
    right
    refine ⟨r, by simp [hdom r hro], ?_⟩
    simp [runOf, isActive]

theorem promote_preserves_host (h : Host)
    (hdom : ∀ r ∈ h.runOrder, r ∈ h.runs) :
    (promote h).log = h.log ∧
    (promote h).receipts = h.receipts ∧
    (promote h).runOrder = h.runOrder ∧
    (∀ r, r ∈ (promote h).runs ↔ r ∈ h.runs) ∧
    (∀ r ∈ h.runs, runOf (promote h) r = runOf h r ∨ (runOf h r = "queued" ∧ runOf (promote h) r = "pending")) := by
  rcases promote_cases h with ⟨heq, _⟩ | ⟨q, hqo, hqq, heq⟩
  · rw [heq]; exact ⟨rfl, rfl, rfl, fun _ => Iff.rfl, fun _ _ => Or.inl rfl⟩
  · rw [heq]
    refine ⟨rfl, rfl, rfl, ?_, ?_⟩
    · intro r; have := hdom q hqo; grind
    · intro r _
      by_cases hrq : r = q
      · subst hrq; right; exact ⟨hqq, by simp [runOf]⟩
      · left; simp [runOf, Map.get_put_of_ne _ (Ne.symm hrq)]

theorem Inv.call_pres {s : State_} (inv : Inv s) {c op : String} (hc : c ∈ s.rows) (hop : op ≠ "none")
    (hcan : (rowOf s c).status = "pending" ∨ (rowOf s c).status = "claimed" ∨ (rowOf s c).status = "unconfirmed") :
    Inv (recoveryProtocol.call s c op) := by
  have hlog : 1 ≤ s.host.log := by have := inv.log_eq; omega
  have hrow_c : rowOf (recoveryProtocol.call s c op) c =
      { rowOf s c with status := "claimed", dispatched := if (rowOf s c).dispatched = 0 then s.host.log else (rowOf s c).dispatched } := by
    simp [rowOf, recoveryProtocol.call]
  have hrow_ne : ∀ d, d ≠ c → rowOf (recoveryProtocol.call s c op) d = rowOf s d := by
    intro d hdc; simp [rowOf, recoveryProtocol.call, Map.get_put_of_ne _ (Ne.symm hdc)]
  have hcall_c : callOf (recoveryProtocol.call s c op) c = { op := op, reply := "" } := by
    simp [callOf, recoveryProtocol.call]
  have hcall_ne : ∀ d, d ≠ c → callOf (recoveryProtocol.call s c op) d = callOf s d := by
    intro d hdc; simp [callOf, recoveryProtocol.call, Map.get_put_of_ne _ (Ne.symm hdc)]
  have hrow_dom : ∀ d, d ∈ (recoveryProtocol.call s c op).rows ↔ d ∈ s.rows := by
    intro d; simp only [recoveryProtocol.call, Map.mem_put]; grind
  have hsub : ∀ p r, Submits (recoveryProtocol.call s c op) p r ↔ Submits s p r := by
    intro p r; simp only [Submits, commandOf]; rw [hrow_dom]; rfl
  have hdisp_pos_c : 0 < (rowOf (recoveryProtocol.call s c op) c).dispatched ∧
      (rowOf (recoveryProtocol.call s c op) c).dispatched ≤ s.host.log := by
    rw [hrow_c]
    have := inv.dispatched_bounds c hc
    dsimp only; split <;> omega
  refine ⟨?_, ?_, ?_, inv.log_eq, ?_, ?_, inv.dom_starts, inv.dom_confirms, ?_, ?_, inv.order_dom, ?_, ?_, ?_, ?_, ?_, inv.late_none, ?_, ?_, ?_, ?_, ?_, ?_, ?_, inv.counts_nonneg, inv.starts_le, inv.runnable_budget, ?_, ?_, inv.held_queue, inv.no_defied⟩
  · intro p q r hp hq; exact inv.uniq_submit p q r ((hsub p r).mp hp) ((hsub q r).mp hq)
  · intro d hd; exact inv.cmd_valid d ((hrow_dom d).mp hd)
  · intro d hd; exact inv.submit_task d ((hrow_dom d).mp hd)
  · intro d; have := inv.dom_calls d; simp only [recoveryProtocol.call, Map.mem_put]; grind
  · intro d; exact (inv.dom_receipts d).trans (hrow_dom d).symm
  · intro m hm; exact (hrow_dom m.cmd).mpr (inv.late_dom m hm)
  · intro d hd; exact (hrow_dom d).mpr (inv.mailbox_dom d hd)
  · intro d hd; exact inv.receipt_kind d ((hrow_dom d).mp hd)
  · intro d hd
    have hd' := (hrow_dom d).mp hd
    by_cases hdc : d = c
    · subst hdc; exact ⟨by omega, hdisp_pos_c.2⟩
    · rw [hrow_ne d hdc]; exact inv.dispatched_bounds d hd'
  · intro d hd hst
    have hd' := (hrow_dom d).mp hd
    have hne : d ≠ c := by rintro rfl; rw [hrow_c] at hst; simp at hst
    rw [hrow_ne d hne] at hst
    rw [hrow_ne d hne, hcall_ne d hne]
    exact inv.unseen d hd' hst
  · intro d hd hcall
    have hd' := (hrow_dom d).mp hd
    by_cases hdc : d = c
    · subst hdc; exact ⟨by rw [hrow_c], hdisp_pos_c.1⟩
    · rw [hrow_ne d hdc]; rw [hcall_ne d hdc] at hcall; exact inv.calling d hd' hcall
  · intro m hm
    have hm' := inv.late_dom m hm
    by_cases hdc : m.cmd = c
    · rw [hdc]; exact hdisp_pos_c.1
    · rw [hrow_ne m.cmd hdc]; exact inv.late_dispatched m hm
  · intro d hd hnone
    have hd' := (hrow_dom d).mp hd
    by_cases hdc : d = c
    · subst hdc; rw [hcall_c] at hnone; exact absurd hnone hop
    · rw [hcall_ne d hdc] at hnone ⊢; exact inv.silent d hd' hnone
  · intro d hd
    have hd' := (hrow_dom d).mp hd
    by_cases hdc : d = c
    · subst hdc; left; rw [hcall_c]
    · rw [hrow_ne d hdc, hcall_ne d hdc]; exact inv.reply_sound d hd'
  · intro d hd
    have hd' := (hrow_dom d).mp hd
    by_cases hdc : d = c
    · subst hdc; rw [hrow_c]; simp
    · rw [hrow_ne d hdc, hcall_ne d hdc]; exact inv.settled_sound d hd'
  · intro d hd hperf
    have hd' := (hrow_dom d).mp hd
    have hp := inv.performed_hist d hd' hperf
    by_cases hdc : d = c
    · subst hdc
      have hne0 : (rowOf s d).dispatched ≠ 0 := by omega
      have hdeq : (rowOf (recoveryProtocol.call s d op) d).dispatched = (rowOf s d).dispatched := by
        rw [hrow_c]; simp [hne0]
      rw [hdeq]; exact hp
    · rw [hrow_ne d hdc]; exact hp
  · intro d hd; exact inv.host_committed d ((hrow_dom d).mp hd)
  · intro r hr hne
    obtain ⟨ho, d, hd, hp⟩ := inv.host_born r hr hne
    exact ⟨ho, d, (hsub d r).mpr hd, hp⟩
  · intro r hr hpos
    obtain ⟨d, hd, hp⟩ := inv.starts_born r hr hpos
    exact ⟨d, (hsub d r).mpr hd, hp⟩
  · intro r hr hst hconf
    obtain ⟨p, hp, hdisp⟩ := inv.unconfirmed_current r hr hst hconf
    refine ⟨p, (hsub p r).mpr hp, ?_⟩
    by_cases hpc : p = c
    · subst hpc
      have hne0 : (rowOf s p).dispatched ≠ 0 := by omega
      have hlog_eq : (recoveryProtocol.call s p op).host.log = s.host.log := rfl
      rw [hrow_c, hlog_eq]; dsimp only; split <;> omega
    · rw [hrow_ne p hpc]; exact hdisp
  · intro b hb
    exact (inv.backups_ok b hb).mono hrow_dom (fun _ => Iff.rfl) (fun _ h => h)

theorem Inv.dispatchReady_pres {s : State_} (inv : Inv s) (fresh : Bool) : Inv (dispatchReady s fresh) := by
  unfold dispatchReady
  split
  · exact inv
  · refine (foldl_keeps (P := fun acc => Inv acc ∧ (∀ c, c ∈ acc.rows ↔ c ∈ s.rows) ∧
        ∀ c ∈ s.rows, ((rowOf s c).status = "pending" ∨ (fresh = true ∧ (rowOf s c).status = "unconfirmed")) →
          (rowOf acc c).status = "pending" ∨ (rowOf acc c).status = "claimed" ∨ (rowOf acc c).status = "unconfirmed")
      ?_ ⟨inv, fun _ => Iff.rfl, fun c _ h => by rcases h with h | ⟨_, h⟩ <;> grind⟩).1
    rintro acc c hc ⟨ih, hdom, hst⟩
    have hcs : c ∈ s.rows := inv.mailbox_dom c hc
    have hca : c ∈ acc.rows := (hdom c).mpr hcs
    dsimp only
    split
    case isFalse => exact ⟨ih, hdom, hst⟩
    case isTrue hcond =>
      simp only [Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq] at hcond
      have hcan := hst c hcs hcond.1
      refine ⟨ih.call_pres hca (by decide) hcan, fun d => ?_, fun d hd hpre => ?_⟩
      · have := hdom d; simp only [recoveryProtocol.call]; grind
      · by_cases hdc : d = c
        · subst hdc; right; left; simp [rowOf, recoveryProtocol.call]
        · simp only [rowOf, recoveryProtocol.call, Map.get_put_of_ne _ (Ne.symm hdc)]
          exact hst d hd hpre

theorem Inv.loseConnection_pres {s : State_} (inv : Inv s) : Inv (loseConnection s) := by
  have hrow_dom : ∀ d, d ∈ (loseConnection s).rows ↔ d ∈ s.rows := by
    intro d; simp [loseConnection]
  have hcall_dom : ∀ d, d ∈ (loseConnection s).calls ↔ d ∈ s.rows := by
    intro d; simp [loseConnection, inv.dom_calls]
  have hsub : ∀ p r, Submits (loseConnection s) p r ↔ Submits s p r := by
    intro p r; simp [Submits, commandOf, loseConnection, hrow_dom]
  have hrow_eq : ∀ d ∈ s.rows, rowOf (loseConnection s) d =
      if (callOf s d).op ≠ "none" then { rowOf s d with status := "unconfirmed" } else rowOf s d := by
    intro d hd
    have hdk : d ∈ Map.keys s.rows := by simpa using hd
    have hdck : d ∈ Map.keys s.calls := by simpa [inv.dom_calls] using hd
    simp only [rowOf, callOf, loseConnection, Map.get_mapBy _ hdk]
    by_cases hop : (Map.get s.calls d).op ≠ "none"
    · have hmem : Set.mem d (Set.filter (Map.keys s.calls) (fun c => decide ((Map.get s.calls c).op ≠ "none"))) = true := by
        simp [hdck, hop]
      rw [hmem, ite_eq_left hop]; rfl
    · have hmem : Set.mem d (Set.filter (Map.keys s.calls) (fun c => decide ((Map.get s.calls c).op ≠ "none"))) = false := by
        simp [hop]
      rw [hmem, ite_eq_right hop]; rfl
  have hcall_eq : ∀ d ∈ s.rows, callOf (loseConnection s) d = NO_CALL := by
    intro d hd
    have hdck : d ∈ Map.keys s.calls := by simpa [inv.dom_calls] using hd
    simp only [callOf, loseConnection, Map.get_mapBy _ hdck]
  have hlate_mem : ∀ m ∈ (loseConnection s).late,
      m ∈ s.late ∨ (m.cmd ∈ s.rows ∧ (callOf s m.cmd).op ≠ "none" ∧ (callOf s m.cmd).reply = "" ∧ receiptOf s.host m.cmd = "none") := by
    intro m hm
    simp only [loseConnection, Set.mem_union, Set.mem_map, Set.mem_filter, Map.mem_keys,
      Bool.and_eq_true, decide_eq_true_eq] at hm
    rcases hm with hm | ⟨c, ⟨⟨hck, hop⟩, hrep, hrec⟩, rfl⟩
    · exact Or.inl hm
    · exact Or.inr ⟨(inv.dom_calls c).mp hck, hop, hrep, hrec⟩
  refine ⟨?_, ?_, ?_, inv.log_eq, ?_, ?_, inv.dom_starts, inv.dom_confirms, ?_, ?_, inv.order_dom, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, inv.counts_nonneg, inv.starts_le, inv.runnable_budget, ?_, ?_, inv.held_queue, inv.no_defied⟩
  · intro p q r hp hq; exact inv.uniq_submit p q r ((hsub p r).mp hp) ((hsub q r).mp hq)
  · intro d hd; exact inv.cmd_valid d ((hrow_dom d).mp hd)
  · intro d hd; exact inv.submit_task d ((hrow_dom d).mp hd)
  · intro d; rw [hcall_dom, hrow_dom]
  · intro d; exact (inv.dom_receipts d).trans (hrow_dom d).symm
  · intro m hm
    rcases hlate_mem m hm with hm | ⟨hcmd, _⟩
    · exact (hrow_dom m.cmd).mpr (inv.late_dom m hm)
    · exact (hrow_dom m.cmd).mpr hcmd
  · intro d hd; exact (hrow_dom d).mpr (inv.mailbox_dom d hd)
  · intro d hd; exact inv.receipt_kind d ((hrow_dom d).mp hd)
  · intro d hd
    have hd' := (hrow_dom d).mp hd
    rw [hrow_eq d hd']; have := inv.dispatched_bounds d hd'; split <;> exact this
  · intro d hd hst
    have hd' := (hrow_dom d).mp hd
    rw [hrow_eq d hd'] at hst
    have hop : (callOf s d).op = "none" := by by_contra hne; simp [hne] at hst
    simp only [hop, ne_eq, not_true_eq_false, ite_false] at hst
    have hu := inv.unseen d hd' hst
    rw [hrow_eq d hd', hcall_eq d hd']
    simp only [hop, ne_eq, not_true_eq_false, ite_false, NO_CALL]
    refine ⟨hu.1, trivial, fun m hm => ?_, hu.2.2.2⟩
    rcases hlate_mem m hm with hm | ⟨_, hmop, _⟩
    · exact hu.2.2.1 m hm
    · intro hEq; rw [hEq] at hmop; exact hmop hop
  · intro d hd hop
    rw [hcall_eq d ((hrow_dom d).mp hd)] at hop; simp [NO_CALL] at hop
  · intro m hm
    rcases hlate_mem m hm with hm | ⟨hcmd, hop, _⟩
    · have hmd := inv.late_dom m hm
      rw [hrow_eq m.cmd hmd]; have := inv.late_dispatched m hm; split <;> exact this
    · rw [hrow_eq m.cmd hcmd]; have := (inv.calling m.cmd hcmd hop).2; split <;> exact this
  · intro m hm
    rcases hlate_mem m hm with hm | ⟨_, _, _, hrec⟩
    · exact inv.late_none m hm
    · exact hrec
  · intro d hd _; rw [hcall_eq d ((hrow_dom d).mp hd)]; rfl
  · intro d hd; left; rw [hcall_eq d ((hrow_dom d).mp hd)]; rfl
  · intro d hd
    have hd' := (hrow_dom d).mp hd
    rw [hrow_eq d hd', hcall_eq d hd']
    have hs := inv.settled_sound d hd'
    split
    case isTrue => simp [NO_CALL]
    case isFalse hop =>
      have hop0 : (callOf s d).op = "none" := Classical.not_not.mp hop
      refine ⟨hs.1, fun hst => ⟨(hs.2 hst).1, rfl, fun m hm => ?_⟩⟩
      rcases hlate_mem m hm with hm | ⟨_, hmop, _⟩
      · exact (hs.2 hst).2.2 m hm
      · intro hEq; rw [hEq] at hmop; exact hmop hop0
  · intro d hd hperf
    have hd' := (hrow_dom d).mp hd
    rw [hrow_eq d hd']; have := inv.performed_hist d hd' hperf; split <;> exact this
  · intro d hd; exact inv.host_committed d ((hrow_dom d).mp hd)
  · intro r hr hne
    obtain ⟨ho, d, hd, hp⟩ := inv.host_born r hr hne
    exact ⟨ho, d, (hsub d r).mpr hd, hp⟩
  · intro r hr hpos
    obtain ⟨d, hd, hp⟩ := inv.starts_born r hr hpos
    exact ⟨d, (hsub d r).mpr hd, hp⟩
  · intro r hr hst hconf
    obtain ⟨p, hp, hdisp⟩ := inv.unconfirmed_current r hr hst hconf
    refine ⟨p, (hsub p r).mpr hp, ?_⟩
    rw [hrow_eq p hp.1]; split <;> exact hdisp
  · intro b hb
    exact (inv.backups_ok b hb).mono hrow_dom (fun _ => Iff.rfl) (fun _ h => h)

theorem Inv.settle_pres {s : State_} (inv : Inv s) {c status : String} (hc : c ∈ s.rows)
    (hok : (status = "committed" ∧ c ∈ s.performed) ∨
           ((status = "expired" ∨ status = "rejected" ∨ status = "cancelled") ∧
             c ∉ s.performed ∧ (∀ m ∈ s.late, m.cmd ≠ c)) ∨
           status = "indeterminate")
    (hnot_unseen : status = "cancelled" → (rowOf s c).dispatched = 0) :
    Inv (recoveryProtocol.settle s c status) := by
  unfold recoveryProtocol.settle
  apply Inv.dispatchReady_pres
  let u : State_ := { s with
    rows := Map.setBy s.rows c fun row => { row with status := status }
    calls := Map.put s.calls c NO_CALL }
  have hrow_dom : ∀ d, d ∈ u.rows ↔ d ∈ s.rows := by intro d; simp only [u]; grind
  have hsub : ∀ p r, Submits u p r ↔ Submits s p r := by
    intro p r; simp only [Submits, commandOf, u, hrow_dom]
  have hrow_c : rowOf u c = { rowOf s c with status := status } := by
    simp [rowOf, u, Map.get_setBy_self]
  have hrow_ne : ∀ d, d ≠ c → rowOf u d = rowOf s d := by
    intro d hdc; simp [rowOf, u, Map.get_setBy_of_ne _ (Ne.symm hdc)]
  have hcall_c : callOf u c = NO_CALL := by simp [callOf, u]
  have hcall_ne : ∀ d, d ≠ c → callOf u d = callOf s d := by
    intro d hdc; simp [callOf, u, Map.get_put_of_ne _ (Ne.symm hdc)]
  have hdisp_eq : ∀ d, (rowOf u d).dispatched = (rowOf s d).dispatched := by
    intro d; by_cases hdc : d = c
    · subst hdc; rw [hrow_c]
    · rw [hrow_ne d hdc]
  refine ⟨?_, ?_, ?_, inv.log_eq, ?_, ?_, inv.dom_starts, inv.dom_confirms, ?_, ?_, inv.order_dom, ?_, ?_, ?_, ?_, ?_, inv.late_none, ?_, ?_, ?_, ?_, ?_, ?_, ?_, inv.counts_nonneg, inv.starts_le, inv.runnable_budget, ?_, ?_, inv.held_queue, inv.no_defied⟩
  · intro p q r hp hq; exact inv.uniq_submit p q r ((hsub p r).mp hp) ((hsub q r).mp hq)
  · intro d hd; exact inv.cmd_valid d ((hrow_dom d).mp hd)
  · intro d hd; exact inv.submit_task d ((hrow_dom d).mp hd)
  · intro d; have := inv.dom_calls d; simp only [u]; grind
  · intro d; rw [inv.dom_receipts, hrow_dom]
  · intro m hm; exact (hrow_dom m.cmd).mpr (inv.late_dom m hm)
  · intro d hd; exact (hrow_dom d).mpr (inv.mailbox_dom d hd)
  · intro d hd; exact inv.receipt_kind d ((hrow_dom d).mp hd)
  · intro d hd; rw [hdisp_eq]; exact inv.dispatched_bounds d ((hrow_dom d).mp hd)
  · intro d hd hst
    have hd' := (hrow_dom d).mp hd
    by_cases hdc : d = c
    · subst hdc
      rw [hrow_c] at hst
      rw [hrow_c, hcall_c]
      rcases hok with ⟨_, _⟩ | ⟨_, hnp, hnl⟩ | _
      · grind
      · have hst' : status = "cancelled" := by grind
        exact ⟨hnot_unseen hst', rfl, hnl, hnp⟩
      · grind
    · rw [hrow_ne d hdc] at hst; rw [hrow_ne d hdc, hcall_ne d hdc]; exact inv.unseen d hd' hst
  · intro d hd hop
    have hd' := (hrow_dom d).mp hd
    by_cases hdc : d = c
    · subst hdc; rw [hcall_c] at hop; simp [NO_CALL] at hop
    · rw [hrow_ne d hdc]; rw [hcall_ne d hdc] at hop; exact inv.calling d hd' hop
  · intro m hm; rw [hdisp_eq]; exact inv.late_dispatched m hm
  · intro d hd hnone
    have hd' := (hrow_dom d).mp hd
    by_cases hdc : d = c
    · subst hdc; rw [hcall_c]; rfl
    · rw [hcall_ne d hdc] at hnone ⊢; exact inv.silent d hd' hnone
  · intro d hd
    have hd' := (hrow_dom d).mp hd
    by_cases hdc : d = c
    · subst hdc; left; rw [hcall_c]; rfl
    · rw [hrow_ne d hdc, hcall_ne d hdc]; exact inv.reply_sound d hd'
  · intro d hd
    have hd' := (hrow_dom d).mp hd
    by_cases hdc : d = c
    · subst hdc; rw [hrow_c, hcall_c]; simp only [NO_CALL]; grind
    · rw [hrow_ne d hdc, hcall_ne d hdc]; exact inv.settled_sound d hd'
  · intro d hd hperf; rw [hdisp_eq]; exact inv.performed_hist d ((hrow_dom d).mp hd) hperf
  · intro d hd; exact inv.host_committed d ((hrow_dom d).mp hd)
  · intro r hr hne
    obtain ⟨ho, d, hd, hp⟩ := inv.host_born r hr hne
    exact ⟨ho, d, (hsub d r).mpr hd, hp⟩
  · intro r hr hpos
    obtain ⟨d, hd, hp⟩ := inv.starts_born r hr hpos
    exact ⟨d, (hsub d r).mpr hd, hp⟩
  · intro r hr hst hconf
    obtain ⟨p, hp, hdisp⟩ := inv.unconfirmed_current r hr hst hconf
    exact ⟨p, (hsub p r).mpr hp, by rw [hdisp_eq]; exact hdisp⟩
  · intro b hb
    exact (inv.backups_ok b hb).mono hrow_dom (fun _ => Iff.rfl) (fun _ h => h)

/-- `finish` 更新单个任务状态并提升队列后，保持宿主机侧全部规律。 -/
theorem finish_host_props (h : Host) (r status : String) (hr : r ∈ h.runs)
    (hdom : ∀ x ∈ h.runOrder, x ∈ h.runs)
    (hord : ∀ x ∈ h.runs, runOf h x ≠ "none" → x ∈ h.runOrder)
    (hns : status ≠ "none" ∧ status ≠ "queued" ∧ status ≠ "pending" ∧ status ≠ "running")
    (hr_ord : r ∈ h.runOrder) :
    let h' := recoveryProtocol.finish h r status
    h'.log = h.log ∧
    h'.receipts = h.receipts ∧
    h'.runOrder = h.runOrder ∧
    (∀ x, x ∈ h'.runs ↔ x ∈ h.runs) ∧
    (∀ x ∈ h.runs,
      (x = r ∧ runOf h' x = status) ∨
      (x ≠ r ∧ (runOf h' x = runOf h x ∨ (runOf h x = "queued" ∧ runOf h' x = "pending")))) ∧
    HeldQueue h' := by
  intro h'
  let mid : Host := { h with runs := Map.put h.runs r status }
  have hh'_eq : h' = promote mid := rfl
  have hmdom : ∀ x ∈ mid.runOrder, x ∈ mid.runs := by
    intro x hx; have := hdom x hx; simp only [mid]; grind
  have hmord : ∀ x ∈ mid.runs, runOf mid x = "queued" → x ∈ mid.runOrder := by
    intro x hx hq
    by_cases hxr : x = r
    · subst hxr; exact hr_ord
    · have hx' : x ∈ h.runs := by simp only [mid] at hx; grind
      have hq' : runOf h x = "queued" := by simpa [runOf, mid, Map.get_put_of_ne _ (Ne.symm hxr)] using hq
      exact hord x hx' (by rw [hq']; decide)
  obtain ⟨hl, hrec, hro, hruns, hstep⟩ := promote_preserves_host mid hmdom
  have hhq := promote_heldQueue mid hmdom hmord
  refine ⟨hl, hrec, hro, fun x => (hruns x).trans (by simp only [mid]; grind), fun x hx => ?_, hhq⟩
  have hxm : x ∈ mid.runs := by simp only [mid]; grind
  rw [hh'_eq]
  rcases hstep x hxm with heq | ⟨hq, hp⟩
  · by_cases hxr : x = r
    · subst hxr; left; exact ⟨rfl, by rw [heq]; simp [runOf, mid]⟩
    · right; exact ⟨hxr, Or.inl (by rw [heq]; simp [runOf, mid, Map.get_put_of_ne _ (Ne.symm hxr)])⟩
  · by_cases hxr : x = r
    · subst hxr; simp [runOf, mid] at hq; exact absurd hq hns.2.1
    · right; exact ⟨hxr, Or.inr ⟨by simpa [runOf, mid, Map.get_put_of_ne _ (Ne.symm hxr)] using hq, hp⟩⟩

set_option maxHeartbeats 6000000 in
/-- 宿主机处理一次请求（线上或迟到）：保持不变量，并且返回值满足 `reply_sound` 规则。 -/
theorem Inv.handle_pres {s : State_} (inv : Inv s) {c op : String} (hc : c ∈ s.rows)
    (hdisp : 0 < (rowOf s c).dispatched)
    (hnot_settled : (rowOf s c).status ≠ "expired" ∧ (rowOf s c).status ≠ "rejected" ∧
      (rowOf s c).status ≠ "cancelled" ∧ (rowOf s c).status ≠ "absent" ∧ (rowOf s c).status ≠ "pending") :
    let res := recoveryProtocol.handle s c op
    Inv res.state ∧
    (res.reply = "committed" ∧ c ∈ res.state.performed ∨
     (res.reply = "expired" ∨ res.reply = "rejected") ∧
       c ∉ res.state.performed ∧ (rowOf res.state c).dispatched = res.state.host.log ∧
       receiptOf res.state.host c = "closed" ∨
     res.reply = "indeterminate" ∨
     res.reply = "closed") := by
  intro res
  have hnot_perf_if_curr : (rowOf s c).dispatched = s.host.log → receiptOf s.host c ≠ "committed" → c ∉ s.performed := by
    intro hcurr hnc hp
    rcases (inv.performed_hist c hc hp).2 with h1 | h2
    · exact absurd h1 hnc
    · omega
  have hrec_kind := inv.receipt_kind c hc
  have hcases :
      -- Case 1: host/performed/defied 不变
      (res.state.host = s.host ∧ res.state.performed = s.performed ∧ res.state.defied = s.defied ∧
       (∀ m ∈ res.state.late, m ∈ s.late) ∧
       (res.reply = "committed" ∧ c ∈ s.performed ∨
        (res.reply = "expired" ∨ res.reply = "rejected") ∧
          c ∉ s.performed ∧ (rowOf s c).dispatched = s.host.log ∧ receiptOf s.host c = "closed" ∨
        res.reply = "indeterminate" ∨
        res.reply = "closed")) ∨
      -- Case 2: 只把 receipt[c] 从 "none" 封口为 "closed" 或 "indeterminate"
      (∃ rc : String, (rc = "closed" ∨ rc = "indeterminate") ∧
        receiptOf s.host c = "none" ∧
        res.state.host = { s.host with receipts := Map.put s.host.receipts c rc } ∧
        res.state.performed = s.performed ∧ res.state.defied = s.defied ∧
        res.state.late = Set.filter s.late (fun m => decide (m.cmd ≠ c)) ∧
        (rc = "closed" → (rowOf s c).dispatched = s.host.log ∧ c ∉ s.performed) ∧
        ((res.reply = "expired" ∨ res.reply = "rejected") ∧ rc = "closed" ∨
         res.reply = "indeterminate" ∧ rc = "indeterminate")) ∨
      -- Case 3: 首次提交 c
      (receiptOf s.host c = "none" ∧
       res.reply = "committed" ∧
       res.state.performed = Set.union s.performed (Set.ofList [c]) ∧
       res.state.defied = Set.ofList [] ∧
       res.state.late = Set.filter s.late (fun m => decide (m.cmd ≠ c)) ∧
       res.state.host.log = s.host.log ∧
       res.state.host.receipts = Map.put s.host.receipts c "committed" ∧
       (∀ r, r ∈ res.state.host.runs ↔ r ∈ s.host.runs) ∧
       (∀ r ∈ res.state.host.runOrder, r ∈ res.state.host.runs) ∧
       (∀ r ∈ res.state.host.runs, runOf res.state.host r ≠ "none" →
         r ∈ res.state.host.runOrder ∧ ∃ d, Submits s d r ∧ (d ∈ s.performed ∨ d = c)) ∧
       (∀ r ∈ res.state.host.runs, (runOf res.state.host r = "queued" ∨ runOf res.state.host r = "pending") →
         Map.get s.starts r ≤ Map.get s.confirms r) ∧
       (∀ r ∈ res.state.host.runs, (runOf res.state.host r = "queued" ∨ runOf res.state.host r = "pending" ∨ runOf res.state.host r = "running") →
         Map.get s.confirms r = 0 → ∃ p, Submits s p r ∧ (rowOf s p).dispatched = s.host.log) ∧
       HeldQueue res.state.host) := by
    dsimp only [res, recoveryProtocol.handle]
    split
    case isFalse hop =>
      unfold handleReconcile recoveryProtocol.close recoveryProtocol.record
      dsimp only
      split
      case isTrue hnone =>
        have hnone' : receiptOf s.host c = "none" := by simpa [receiptOf] using hnone
        by_cases hcurr : (rowOf s c).dispatched = s.host.log
        · have hcb : decide ((Map.get s.rows c).dispatched = s.host.log) = true := decide_eq_true hcurr
          right; left
          refine ⟨"closed", Or.inl rfl, hnone', ?_, ?_, ?_, ?_,
            fun _ => ⟨hcurr, hnot_perf_if_curr hcurr (by simp [hnone'])⟩,
            Or.inl ⟨Or.inl ?_, rfl⟩⟩
          · simp only [hcb, ite_true]
          · simp only [hcb, ite_true, Map.get_put_self, hnone', decide_true, Bool.true_and,
              show decide ("closed" = "committed") = false by decide, Bool.false_eq_true, ite_false]
          · simp only [hcb, ite_true, Map.get_put_self, hnone', decide_true, Bool.true_and,
              show decide ("closed" = "committed") = false by decide, Bool.false_and, Bool.false_eq_true, ite_false]
          · simp only [hcb, ite_true, Map.get_put_self,
              show decide ("closed" = "none") = false by decide, Bool.false_eq_true, ite_false]
          · simp only [hcb, ite_true, Map.get_put_self, decide_true]
        · have hcb : decide ((Map.get s.rows c).dispatched = s.host.log) = false := decide_eq_false hcurr
          right; left
          refine ⟨"indeterminate", Or.inr rfl, hnone', ?_, ?_, ?_, ?_,
            fun h => by simp at h, Or.inr ⟨?_, rfl⟩⟩
          · simp only [hcb, Bool.false_eq_true, ite_false]
          · simp only [hcb, Bool.false_eq_true, ite_false, Map.get_put_self, hnone', decide_true, Bool.true_and,
              show decide ("indeterminate" = "committed") = false by decide, ite_false]
          · simp only [hcb, Bool.false_eq_true, ite_false, Map.get_put_self, hnone', decide_true, Bool.true_and,
              show decide ("indeterminate" = "committed") = false by decide, Bool.false_and, ite_false]
          · simp only [hcb, Bool.false_eq_true, ite_false, Map.get_put_self,
              show decide ("indeterminate" = "none") = false by decide, ite_false]
          · simp only [hcb, Bool.false_eq_true, ite_false, Map.get_put_self,
              show decide ("indeterminate" = "closed") = false by decide]
      case isFalse hnn =>
        have hnn' : receiptOf s.host c ≠ "none" := by simpa [receiptOf] using hnn
        have hnnb : decide (Map.get s.host.receipts c = "none") = false := decide_eq_false hnn'
        left
        refine ⟨rfl, ?_, ?_, ?_, ?_⟩
        · simp only [hnnb, Bool.false_and, Bool.false_eq_true, ite_false]
        · simp only [hnnb, Bool.false_and, Bool.false_eq_true, ite_false]
        · intro m hm; simp only [hnnb, Bool.false_eq_true, ite_false, Set.mem_filter] at hm; exact hm.1
        · rcases hrec_kind with h0 | hcm | hcl | hind
          · exact absurd h0 hnn'
          · left; exact ⟨by simp [hcm], inv.host_committed c hc hcm⟩
          · by_cases hcurr : (rowOf s c).dispatched = s.host.log
            · right; left; exact ⟨Or.inl (by simp [hcl, hcurr]), hnot_perf_if_curr hcurr (by simp [hcl]), hcurr, hcl⟩
            · right; right; left; simp [hcl, hcurr]
          · right; right; left; simp [hind]
    case isTrue hop =>
      generalize hhc : handleConsume s c = hd
      unfold handleConsume at hhc
      dsimp only at hhc
      split at hhc
      case isTrue hcm =>
        subst hhc
        have hcm' : receiptOf s.host c = "committed" := by simpa [receiptOf] using hcm
        have hnnb : decide (Map.get s.host.receipts c = "none") = false := by simp [hcm']
        left
        refine ⟨rfl, by simp only [hnnb, Bool.false_and, Bool.false_eq_true, ite_false],
          by simp only [hnnb, Bool.false_and, Bool.false_eq_true, ite_false],
          fun m hm => by simp only [hnnb, Bool.false_eq_true, ite_false, Set.mem_filter] at hm; exact hm.1,
          Or.inl ⟨rfl, inv.host_committed c hc hcm'⟩⟩
      case isFalse hncm =>
      have hncm' : receiptOf s.host c ≠ "committed" := by simpa [receiptOf] using hncm
      split at hhc
      case isTrue hmay =>
        simp only [Bool.and_eq_true, Bool.or_eq_true, Bool.not_eq_true', decide_eq_true_eq] at hmay
        have hdiff : (rowOf s c).dispatched ≠ s.host.log := hmay.2
        have hcb : decide ((Map.get s.rows c).dispatched = s.host.log) = false := decide_eq_false hdiff
        unfold recoveryProtocol.close recoveryProtocol.record at hhc
        dsimp only at hhc
        split at hhc
        case isTrue hnone =>
          subst hhc
          have hnone' : receiptOf s.host c = "none" := by simpa [receiptOf] using hnone
          right; left
          refine ⟨"indeterminate", Or.inr rfl, hnone',
            by simp only [hcb, Bool.false_eq_true, ite_false],
            by simp only [hcb, Bool.false_eq_true, ite_false, Map.get_put_self, hnone', decide_true, Bool.true_and,
              show decide ("indeterminate" = "committed") = false by decide, ite_false],
            by simp only [hcb, Bool.false_eq_true, ite_false, Map.get_put_self, hnone', decide_true, Bool.true_and,
              show decide ("indeterminate" = "committed") = false by decide, Bool.false_and, ite_false],
            by simp only [hcb, Bool.false_eq_true, ite_false, Map.get_put_self,
              show decide ("indeterminate" = "none") = false by decide, ite_false],
            fun h => by simp at h, Or.inr ⟨rfl, rfl⟩⟩
        case isFalse hnn =>
          subst hhc
          have hnn' : receiptOf s.host c ≠ "none" := by simpa [receiptOf] using hnn
          have hnnb : decide (Map.get s.host.receipts c = "none") = false := decide_eq_false hnn'
          left
          refine ⟨rfl, by simp only [hnnb, Bool.false_and, Bool.false_eq_true, ite_false],
            by simp only [hnnb, Bool.false_and, Bool.false_eq_true, ite_false],
            fun m hm => by simp only [hnnb, Bool.false_eq_true, ite_false, Set.mem_filter] at hm; exact hm.1,
            Or.inr (Or.inr (Or.inl rfl))⟩
      case isFalse hnomay =>
      split at hhc
      case isTrue horphan =>
        simp only [Bool.and_eq_true, Bool.not_eq_true', decide_eq_true_eq] at horphan
        have hcurr : (rowOf s c).dispatched = s.host.log := by
          simp only [Bool.and_eq_true, Bool.or_eq_true, Bool.not_eq_true', decide_eq_true_eq, not_and] at hnomay
          have := hnomay (Or.inr horphan.2)
          simp only [rowOf]; omega
        have hcb : decide ((Map.get s.rows c).dispatched = s.host.log) = true := decide_eq_true hcurr
        unfold recoveryProtocol.close recoveryProtocol.record at hhc
        dsimp only at hhc
        split at hhc
        case isTrue hnone =>
          subst hhc
          have hnone' : receiptOf s.host c = "none" := by simpa [receiptOf] using hnone
          right; left
          refine ⟨"closed", Or.inl rfl, hnone',
            by simp only [hcb, ite_true],
            by simp only [Map.get_put_self, hnone', decide_true, Bool.true_and,
              show decide ("closed" = "committed") = false by decide, Bool.false_eq_true, ite_false],
            by simp only [Map.get_put_self, hnone', decide_true, Bool.true_and,
              show decide ("closed" = "committed") = false by decide, Bool.false_and, Bool.false_eq_true, ite_false],
            by simp only [Map.get_put_self,
              show decide ("closed" = "none") = false by decide, Bool.false_eq_true, ite_false],
            fun _ => ⟨hcurr, hnot_perf_if_curr hcurr hncm'⟩, Or.inl ⟨Or.inr (by simp [hnone']), rfl⟩⟩
        case isFalse hnn =>
          subst hhc
          have hnn' : receiptOf s.host c ≠ "none" := by simpa [receiptOf] using hnn
          have hnnb : decide (Map.get s.host.receipts c = "none") = false := decide_eq_false hnn'
          left
          refine ⟨rfl, by simp only [hnnb, Bool.false_and, Bool.false_eq_true, ite_false],
            by simp only [hnnb, Bool.false_and, Bool.false_eq_true, ite_false],
            fun m hm => by simp only [hnnb, Bool.false_eq_true, ite_false, Set.mem_filter] at hm; exact hm.1, ?_⟩
          rcases hrec_kind with h0 | hcm | hcl | hind
          · exact absurd h0 hnn'
          · exact absurd hcm hncm'
          · right; left; exact ⟨Or.inr (by simp [hcl]), hnot_perf_if_curr hcurr hncm', hcurr, hcl⟩
          · right; right; left; simp [hind]
      case isFalse _ =>
      split at hhc
      case isTrue hnn =>
        subst hhc
        have hnn' : receiptOf s.host c ≠ "none" := by simpa [receiptOf] using hnn
        have hnnb : decide (Map.get s.host.receipts c = "none") = false := decide_eq_false hnn'
        left
        refine ⟨rfl, by simp only [hnnb, Bool.false_and, Bool.false_eq_true, ite_false],
          by simp only [hnnb, Bool.false_and, Bool.false_eq_true, ite_false],
          fun m hm => by simp only [hnnb, Bool.false_eq_true, ite_false, Set.mem_filter] at hm; exact hm.1,
          Or.inr (Or.inr (Or.inr rfl))⟩
      case isFalse hnone =>
        have hnone' : receiptOf s.host c = "none" := by simpa [receiptOf] using hnone
        have hrec_done : recoveryProtocol.record s.host c "committed" =
            { s.host with receipts := Map.put s.host.receipts c "committed" } := by
          simp [recoveryProtocol.record, hnone']
        right; right
        split at hhc
        case isTrue hcreate =>
          subst hhc
          have hcreate' : (commandOf s c).kind = "create" := by simpa using hcreate
          have hncov : coversSubmit s c = false := by simp [coversSubmit, hcreate']
          refine ⟨hnone', rfl, by simp [hnone', hrec_done], by simp [hncov, inv.no_defied],
            by simp [hrec_done], by simp [hrec_done], by simp [hrec_done],
            fun _ => by simp [hrec_done],
            fun r hr => by simpa [hrec_done] using inv.order_dom r (by simpa [hrec_done] using hr),
            fun r hr hne => by
              obtain ⟨ho, d, hd, hp⟩ := inv.host_born r (by simpa [hrec_done] using hr) (by simpa [hrec_done] using hne)
              exact ⟨by simpa [hrec_done] using ho, d, hd, Or.inl hp⟩,
            fun r hr hst => inv.runnable_budget r (by simpa [hrec_done] using hr) (by simpa [hrec_done] using hst),
            fun r hr hst hc0 => inv.unconfirmed_current r (by simpa [hrec_done] using hr) (by simpa [hrec_done] using hst) hc0,
            by simpa [HeldQueue, heldRuns, hrec_done] using inv.held_queue⟩
        case isFalse hncreate =>
        split at hhc
        case isTrue hstop =>
          subst hhc
          have hstop' : (commandOf s c).kind = "stop" := by simpa using hstop
          let r := (commandOf s c).task
          let done : Host := { s.host with receipts := Map.put s.host.receipts c "committed" }
          let h' := stopRun done r (stopView s c)
          have h_stop_props :
              h'.log = s.host.log ∧
              h'.receipts = Map.put s.host.receipts c "committed" ∧
              h'.runOrder = s.host.runOrder ∧
              (∀ x, x ∈ h'.runs ↔ x ∈ s.host.runs) ∧
              (∀ x ∈ s.host.runs, runOf h' x ≠ "none" →
                x ∈ s.host.runOrder ∧ ∃ d, Submits s d x ∧ d ∈ s.performed) ∧
              (∀ x ∈ s.host.runs, (runOf h' x = "queued" ∨ runOf h' x = "pending") →
                Map.get s.starts x ≤ Map.get s.confirms x) ∧
              (∀ x ∈ s.host.runs, (runOf h' x = "queued" ∨ runOf h' x = "pending" ∨ runOf h' x = "running") →
                Map.get s.confirms x = 0 → ∃ p, Submits s p x ∧ (rowOf s p).dispatched = s.host.log) ∧
              HeldQueue h' ∧
              ((stopView s c = s.host.log ∨ (stopView s c ≤ 0 ∧ s.host.log ≤ 1)) →
                runOf h' r ≠ "queued" ∧ runOf h' r ≠ "pending" ∧ runOf h' r ≠ "running") ∧
              (runOf h' r = "queued" ∨ runOf h' r = "pending" ∨ runOf h' r = "running" →
                runOf s.host r = "queued" ∨ runOf s.host r = "pending" ∨ runOf s.host r = "running") := by
            dsimp only [h', stopRun]
            split
            case isTrue hskip =>
              have hskip' : stopView s c ≠ s.host.log ∧ (0 < stopView s c ∨ 1 < s.host.log) := by
                simp only [Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq] at hskip; exact hskip
              refine ⟨rfl, rfl, rfl, fun _ => Iff.rfl,
                fun x hx hne => inv.host_born x hx hne,
                fun x hx hst => inv.runnable_budget x hx hst,
                fun x hx hst hc0 => inv.unconfirmed_current x hx hst hc0,
                by simpa [HeldQueue, heldRuns] using inv.held_queue,
                fun hok => by omega,
                fun hst => hst⟩
            case isFalse hact =>
              split
              case isTrue hfin =>
                have hr_ne_none : runOf s.host r ≠ "none" := by
                  simp [done] at hfin; simp only [runOf]; grind
                have hr_dom : r ∈ s.host.runs := by
                  by_contra hn
                  have : Map.get s.host.runs r = "" := by
                    rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]; rfl
                  simp only [done] at hfin; rw [this] at hfin; simp at hfin
                have hr_ord : r ∈ s.host.runOrder := (inv.host_born r hr_dom hr_ne_none).1
                obtain ⟨fl, frec, fro, fruns, fstep, fhq⟩ := finish_host_props done r "interrupted" hr_dom inv.order_dom
                  (fun x hx hne => (inv.host_born x hx hne).1) (by decide) hr_ord
                refine ⟨fl, frec, fro, fruns, ?_, ?_, ?_, fhq, ?_, ?_⟩
                · intro x hx hne
                  rcases fstep x hx with ⟨rfl, _⟩ | ⟨_, heq | ⟨hq, _⟩⟩
                  · exact inv.host_born r hr_dom hr_ne_none
                  · rw [heq] at hne; exact inv.host_born x hx hne
                  · exact inv.host_born x hx (by rw [hq]; decide)
                · intro x hx hst
                  rcases fstep x hx with ⟨rfl, heq⟩ | ⟨_, heq | ⟨hq, _⟩⟩
                  · rw [heq] at hst; grind
                  · rw [heq] at hst; exact inv.runnable_budget x hx hst
                  · exact inv.runnable_budget x hx (Or.inl hq)
                · intro x hx hst hc0
                  rcases fstep x hx with ⟨rfl, heq⟩ | ⟨_, heq | ⟨hq, _⟩⟩
                  · rw [heq] at hst; grind
                  · rw [heq] at hst; exact inv.unconfirmed_current x hx hst hc0
                  · exact inv.unconfirmed_current x hx (Or.inl hq) hc0
                · intro _
                  rcases fstep r hr_dom with ⟨_, heq⟩ | ⟨hne, _⟩
                  · rw [heq]; decide
                  · exact absurd rfl hne
                · intro hst
                  rcases fstep r hr_dom with ⟨_, heq⟩ | ⟨hne, _⟩
                  · rw [heq] at hst; grind
                  · exact absurd rfl hne
              case isFalse hnofin =>
                split
                case isTrue hrunning =>
                  have hr_run : runOf s.host r = "running" := by simpa [runOf, done] using hrunning
                  have hr_dom : r ∈ s.host.runs := by
                    by_contra hn
                    have : Map.get s.host.runs r = "" := by
                      rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]; rfl
                    simp [runOf] at hr_run; rw [this] at hr_run; simp at hr_run
                  refine ⟨rfl, rfl, rfl, fun x => by grind, ?_, ?_, ?_, ?_, ?_, ?_⟩
                  · intro x hx hne
                    by_cases hxr : x = r
                    · subst hxr; exact inv.host_born r hr_dom (by rw [hr_run]; decide)
                    · simp only [runOf, Map.get_put_of_ne _ (Ne.symm hxr)] at hne
                      exact inv.host_born x hx hne
                  · intro x hx hst
                    by_cases hxr : x = r
                    · subst hxr; simp [runOf] at hst
                    · simp only [runOf, Map.get_put_of_ne _ (Ne.symm hxr)] at hst
                      exact inv.runnable_budget x hx hst
                  · intro x hx hst hc0
                    by_cases hxr : x = r
                    · subst hxr; simp [runOf] at hst
                    · simp only [runOf, Map.get_put_of_ne _ (Ne.symm hxr)] at hst
                      exact inv.unconfirmed_current x hx hst hc0
                  · intro _; right; refine ⟨r, by simp, by simp [runOf, isActive]⟩
                  · intro _; simp [runOf]
                  · intro hst; simp [runOf] at hst
                case isFalse hnotrun =>
                  have hr_not_qpr : runOf s.host r ≠ "queued" ∧ runOf s.host r ≠ "pending" ∧ runOf s.host r ≠ "running" := by
                    simp [done] at hnofin hnotrun
                    simp only [runOf]
                    grind
                  refine ⟨rfl, rfl, rfl, fun _ => Iff.rfl,
                    fun x hx hne => inv.host_born x hx hne,
                    fun x hx hst => inv.runnable_budget x hx hst,
                    fun x hx hst hc0 => inv.unconfirmed_current x hx hst hc0,
                    by simpa [HeldQueue, heldRuns] using inv.held_queue,
                    fun _ => hr_not_qpr,
                    fun hst => hst⟩
          obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10⟩ := h_stop_props
          have hno_defy : ¬ (coversSubmit s c = true ∧
              (Map.get s.confirms r = 0 ∨ (rowOf s c).view = s.host.log) ∧
              (runOf h' r = "queued" ∨ runOf h' r = "pending" ∨ runOf h' r = "running")) := by
            rintro ⟨hcov, hcv, hqpr⟩
            have hqpr_old := h10 hqpr
            have hr_dom : r ∈ s.host.runs := by
              by_contra hn
              have : Map.get s.host.runs r = "" := by
                rw [Map.get, Std.ExtTreeMap.getD_eq_fallback (by simpa using hn)]; rfl
              simp [runOf] at hqpr_old; rw [this] at hqpr_old; grind
            have hview_eq : stopView s c = s.host.log := by
              rcases hcv with hc0 | hvc
              · obtain ⟨p1, hp1, hdisp1⟩ := inv.unconfirmed_current r hr_dom hqpr_old hc0
                simp only [coversSubmit, Bool.and_eq_true, Set.exists_eq_true, Map.mem_keys, decide_eq_true_eq] at hcov
                obtain ⟨_, p2, hp2_dom, ⟨⟨hp2_k, hp2_t⟩, hp2_bef⟩⟩ := hcov
                have hp_eq : p1 = p2 := inv.uniq_submit p1 p2 r hp1 ⟨hp2_dom, hp2_k, hp2_t⟩
                subst hp_eq
                have htc : (Set.exists (Map.keys s.rows) fun p =>
                    decide ((commandOf s p).kind = "submit") &&
                    decide ((commandOf s p).task = (commandOf s c).task) &&
                    decide ((Map.get s.rows p).dispatched = s.host.log) &&
                    isBefore s p c) = true := by
                  simp only [Set.exists_eq_true, Map.mem_keys, Bool.and_eq_true, decide_eq_true_eq]
                  exact ⟨p1, hp1.1, ⟨⟨hp1.2.1, hp1.2.2⟩, hdisp1⟩, hp2_bef⟩
                simp [stopView, htc]
              · unfold stopView; dsimp only; split
                · rfl
                · exact hvc
            have hbad := h9 (Or.inl hview_eq)
            grind
          have hh'_eq : stopRun (recoveryProtocol.record s.host c "committed") (commandOf s c).task (stopView s c) = h' := by
            simp [hrec_done, h', done, r]
          refine ⟨hnone', rfl, by rw [hh'_eq]; simp [hnone', h2], ?_, by rw [hh'_eq]; simp [h2],
            by rw [hh'_eq]; exact h1, by rw [hh'_eq]; exact h2,
            fun x => by rw [hh'_eq]; exact h4 x,
            fun x hx => by rw [hh'_eq] at hx ⊢; rw [h3] at hx; exact (h4 x).mpr (inv.order_dom x hx),
            fun x hx hne => by
              rw [hh'_eq] at hx hne ⊢
              obtain ⟨ho, d, hd, hp⟩ := h5 x ((h4 x).mp hx) hne
              exact ⟨by rw [h3]; exact ho, d, hd, Or.inl hp⟩,
            fun x hx hst => by rw [hh'_eq] at hx hst; exact h6 x ((h4 x).mp hx) hst,
            fun x hx hst hc0 => by rw [hh'_eq] at hx hst; exact h7 x ((h4 x).mp hx) hst hc0,
            by rw [hh'_eq]; exact h8⟩
          · rw [hh'_eq]
            simp only [hnone', h2, Map.get_put_self, Bool.and_eq_true, Bool.or_eq_true,
              decide_eq_true_eq, Set.mem_ofList, inv.no_defied]
            split
            case isTrue hcond => exfalso; exact hno_defy ⟨hcond.1.1.2, hcond.1.2, by grind⟩
            case isFalse => rfl
        case isFalse hnstop =>
          subst hhc
          have hsub_kind : (commandOf s c).kind = "submit" := by
            have := inv.cmd_valid c hc; simp at hncreate hnstop; grind
          let r := (commandOf s c).task
          have hr_dom : r ∈ s.host.runs := inv.submit_task c hc hsub_kind
          have hncov : coversSubmit s c = false := by simp [coversSubmit, hsub_kind]
          let isStale : Bool := decide ((rowOf s c).dispatched ≠ s.host.log) ||
            (decide (0 < (rowOf s c).view) && decide ((rowOf s c).view ≠ s.host.log))
          let stNew : String := if isStale = true then "heldQueued" else "queued"
          let mid : Host := {
            log := s.host.log, hasConversation := s.host.hasConversation,
            receipts := Map.put s.host.receipts c "committed",
            runs := Map.put s.host.runs r stNew,
            runOrder := s.host.runOrder ++ [r] }
          have hmid_dom : ∀ x, x ∈ mid.runs ↔ x ∈ s.host.runs := by
            intro x; simp only [mid]; grind
          have hmid_ro_dom : ∀ x ∈ mid.runOrder, x ∈ mid.runs := by
            intro x hx
            simp only [mid, _root_.List.mem_append, _root_.List.mem_singleton] at hx
            rcases hx with hx | rfl
            · exact (hmid_dom x).mpr (inv.order_dom x hx)
            · exact (hmid_dom r).mpr hr_dom
          have hmid_ord : ∀ x ∈ mid.runs, runOf mid x = "queued" → x ∈ mid.runOrder := by
            intro x hx hq
            by_cases hxr : x = r
            · subst hxr; simp [mid]
            · have hx' := (hmid_dom x).mp hx
              have hq' : runOf s.host x = "queued" := by simpa [runOf, mid, Map.get_put_of_ne _ (Ne.symm hxr)] using hq
              have := (inv.host_born x hx' (by rw [hq']; decide)).1
              simp [mid, this]
          obtain ⟨pl, prec, pro, pruns, pstep⟩ := promote_preserves_host mid hmid_ro_dom
          have phq := promote_heldQueue mid hmid_ro_dom hmid_ord
          have hfresh_r : isStale = false → Map.get s.starts r = 0 ∧ (rowOf s c).dispatched = s.host.log := by
            intro hnf
            have hcurr : (rowOf s c).dispatched = s.host.log := by
              dsimp only [isStale] at hnf
              simp only [Bool.or_eq_false_iff, decide_eq_false_iff_not] at hnf
              by_contra hne; exact hnf.1 hne
            have hnp : c ∉ s.performed := hnot_perf_if_curr hcurr (by simp [hnone'])
            have hst0 : Map.get s.starts r = 0 := by
              have hnn := (inv.counts_nonneg r hr_dom).1
              by_contra hnz
              have hpos : 0 < Map.get s.starts r := by omega
              obtain ⟨d, hd, hdp⟩ := inv.starts_born r hr_dom hpos
              have heq : d = c := inv.uniq_submit d c r hd ⟨hc, hsub_kind, rfl⟩
              subst heq; exact hnp hdp
            exact ⟨hst0, hcurr⟩
          have hmid_eq : (promote { (recoveryProtocol.record s.host c "committed") with
              runs := Map.put (recoveryProtocol.record s.host c "committed").runs (commandOf s c).task
                (if (decide ((Map.get s.rows c).dispatched ≠ s.host.log) ||
                    (decide ((Map.get s.rows c).view > 0) && decide ((Map.get s.rows c).view ≠ s.host.log))) = true
                  then "heldQueued" else "queued"),
              runOrder := (recoveryProtocol.record s.host c "committed").runOrder ++ [(commandOf s c).task] }) = promote mid := by
            simp [hrec_done, mid, stNew, isStale, r, rowOf]
          refine ⟨hnone', rfl, by rw [hmid_eq]; simp [hnone', prec, mid], by simp [hncov, inv.no_defied],
            by rw [hmid_eq]; simp [prec, mid], by rw [hmid_eq]; simp [pl, mid], by rw [hmid_eq]; simp [prec, mid],
            fun x => by rw [hmid_eq]; exact (pruns x).trans (hmid_dom x),
            fun x hx => by rw [hmid_eq] at hx ⊢; exact (pruns x).mpr (hmid_ro_dom x (by rw [pro] at hx; exact hx)),
            fun x hx hne => ?_, fun x hx hst => ?_, fun x hx hst hc0 => ?_, by rw [hmid_eq]; exact phq⟩
          · rw [hmid_eq] at hx hne ⊢
            have hxm := (pruns x).mp hx
            have hxs := (hmid_dom x).mp hxm
            by_cases hxr : x = r
            · subst hxr
              exact ⟨by rw [pro]; simp [mid], c, ⟨hc, hsub_kind, rfl⟩, Or.inr rfl⟩
            · have hne_old : runOf s.host x ≠ "none" := by
                rcases pstep x hxm with heq | ⟨hq, _⟩
                · rw [heq] at hne; simpa [runOf, mid, Map.get_put_of_ne _ (Ne.symm hxr)] using hne
                · simpa [runOf, mid, Map.get_put_of_ne _ (Ne.symm hxr)] using (by rw [hq]; decide : runOf mid x ≠ "none")
              obtain ⟨ho, d, hd, hp⟩ := inv.host_born x hxs hne_old
              exact ⟨by rw [pro]; simp [mid, ho], d, hd, Or.inl hp⟩
          · rw [hmid_eq] at hx hst
            have hxm := (pruns x).mp hx
            have hxs := (hmid_dom x).mp hxm
            have hmid_qp : runOf mid x = "queued" ∨ runOf mid x = "pending" := by
              rcases pstep x hxm with heq | ⟨hq, _⟩
              · rw [heq] at hst; exact hst
              · exact Or.inl hq
            by_cases hxr : x = r
            · subst hxr
              simp only [runOf, mid, Map.get_put_self] at hmid_qp
              have hnf : isStale = false := by cases h' : isStale <;> simp [stNew, h'] at hmid_qp <;> rfl
              have ⟨hst0, _⟩ := hfresh_r hnf
              have := (inv.counts_nonneg r hr_dom).2
              omega
            · simp only [runOf, mid, Map.get_put_of_ne _ (Ne.symm hxr)] at hmid_qp
              exact inv.runnable_budget x hxs hmid_qp
          · rw [hmid_eq] at hx hst
            have hxm := (pruns x).mp hx
            have hxs := (hmid_dom x).mp hxm
            have hmid_qpr : runOf mid x = "queued" ∨ runOf mid x = "pending" ∨ runOf mid x = "running" := by
              rcases pstep x hxm with heq | ⟨hq, _⟩
              · rw [heq] at hst; exact hst
              · exact Or.inl hq
            by_cases hxr : x = r
            · subst hxr
              simp only [runOf, mid, Map.get_put_self] at hmid_qpr
              have hnf : isStale = false := by cases h' : isStale <;> simp [stNew, h'] at hmid_qpr <;> rfl
              have ⟨_, hcurr⟩ := hfresh_r hnf
              exact ⟨c, ⟨hc, hsub_kind, rfl⟩, hcurr⟩
            · simp only [runOf, mid, Map.get_put_of_ne _ (Ne.symm hxr)] at hmid_qpr
              exact inv.unconfirmed_current x hxs hmid_qpr hc0
  have hbase_eq : res.state.scenario = s.scenario ∧ res.state.rows = s.rows ∧ res.state.calls = s.calls ∧
      res.state.mailbox = s.mailbox ∧ res.state.logs = s.logs ∧ res.state.backups = s.backups ∧
      res.state.starts = s.starts ∧ res.state.confirms = s.confirms := by
    simp [res, recoveryProtocol.handle]
  obtain ⟨hsc, hrows, hcalls, hmb, hlogs, hbks, hst, hcf⟩ := hbase_eq
  rcases hcases with ⟨hh, hpf, hdf, hlt, hrep⟩ | ⟨rc, hrc, hnone, hh, hpf, hdf, hlt, hcl, hrep⟩ |
      ⟨hnone, hrep, hpf, hdf, hlt, hlog, hrec, hruns, hro_dom, hborn, hbud, hunconf, hhq⟩
  · -- Case 1: host/performed/defied 不变
    refine ⟨⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩, ?_⟩
    · simpa [Submits, commandOf, hsc, hrows] using inv.uniq_submit
    · simpa [commandOf, hsc, hrows] using inv.cmd_valid
    · simpa [commandOf, hsc, hrows, hh] using inv.submit_task
    · simpa [hh, hlogs] using inv.log_eq
    · simpa [hcalls, hrows] using inv.dom_calls
    · simpa [hh, hrows] using inv.dom_receipts
    · simpa [hst, hh] using inv.dom_starts
    · simpa [hcf, hh] using inv.dom_confirms
    · intro m hm; rw [hrows]; exact inv.late_dom m (hlt m hm)
    · simpa [hmb, hrows] using inv.mailbox_dom
    · simpa [hh] using inv.order_dom
    · simpa [hh, hrows] using inv.receipt_kind
    · simpa [rowOf, hrows, hh] using inv.dispatched_bounds
    · intro d hd hst'
      rw [hrows] at hd; simp only [rowOf, callOf, hrows, hcalls, hpf] at hst' ⊢
      obtain ⟨u1, u2, u3, u4⟩ := inv.unseen d hd hst'
      exact ⟨u1, u2, fun m hm => u3 m (hlt m hm), u4⟩
    · simpa [rowOf, callOf, hrows, hcalls] using inv.calling
    · intro m hm; simp only [rowOf, hrows]; exact inv.late_dispatched m (hlt m hm)
    · intro m hm; rw [hh]; exact inv.late_none m (hlt m hm)
    · simpa [callOf, hrows, hcalls] using inv.silent
    · simpa [rowOf, callOf, hrows, hcalls, hpf, hh] using inv.reply_sound
    · intro d hd
      rw [hrows] at hd; simp only [rowOf, callOf, hrows, hcalls, hpf]
      obtain ⟨s1, s2⟩ := inv.settled_sound d hd
      exact ⟨s1, fun hs => ⟨(s2 hs).1, (s2 hs).2.1, fun m hm => (s2 hs).2.2 m (hlt m hm)⟩⟩
    · simpa [rowOf, hrows, hpf, hh] using inv.performed_hist
    · simpa [hrows, hh, hpf] using inv.host_committed
    · simpa [Submits, commandOf, hsc, hrows, hh, hpf] using inv.host_born
    · simpa [Submits, commandOf, hsc, hrows, hh, hst, hpf] using inv.starts_born
    · simpa [hh, hst, hcf] using inv.counts_nonneg
    · simpa [hh, hst, hcf] using inv.starts_le
    · simpa [hh, hst, hcf] using inv.runnable_budget
    · simpa [Submits, commandOf, rowOf, hsc, hrows, hh, hcf] using inv.unconfirmed_current
    · intro b hb; rw [hbks] at hb
      simpa [hsc, hrows, hh, hpf] using inv.backups_ok b hb
    · simpa [hh] using inv.held_queue
    · rw [hdf, inv.no_defied]
    · simpa [rowOf, hrows, hpf, hh] using hrep
  · -- Case 2: 只把 receipt[c] 从 "none" 封口为 rc ∈ {"closed", "indeterminate"}
    have hrec_dom : ∀ d, d ∈ res.state.host.receipts ↔ d ∈ s.rows := by
      intro d; rw [hh]; have := inv.dom_receipts d; grind
    have hrec_eq : ∀ d, receiptOf res.state.host d = if d = c then rc else receiptOf s.host d := by
      intro d; rw [hh]; by_cases hdc : d = c
      · subst hdc; simp [receiptOf]
      · simp [receiptOf, Map.get_put_of_ne _ (Ne.symm hdc), hdc]
    have hlt_sub : ∀ m ∈ res.state.late, m ∈ s.late ∧ m.cmd ≠ c := by
      intro m hm; rw [hlt] at hm; simpa using hm
    refine ⟨⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩, ?_⟩
    · simpa [Submits, commandOf, hsc, hrows] using inv.uniq_submit
    · simpa [commandOf, hsc, hrows] using inv.cmd_valid
    · simpa [commandOf, hsc, hrows, hh] using inv.submit_task
    · simpa [hh, hlogs] using inv.log_eq
    · simpa [hcalls, hrows] using inv.dom_calls
    · intro d; rw [hrows]; exact hrec_dom d
    · simpa [hst, hh] using inv.dom_starts
    · simpa [hcf, hh] using inv.dom_confirms
    · intro m hm; rw [hrows]; exact inv.late_dom m (hlt_sub m hm).1
    · simpa [hmb, hrows] using inv.mailbox_dom
    · simpa [hh] using inv.order_dom
    · intro d hd; rw [hrows] at hd; rw [hrec_eq d]
      by_cases hdc : d = c
      · rw [if_pos hdc]; rcases hrc with rfl | rfl <;> simp [ReceiptKind]
      · rw [if_neg hdc]; exact inv.receipt_kind d hd
    · simpa [rowOf, hrows, hh] using inv.dispatched_bounds
    · intro d hd hst'
      rw [hrows] at hd; simp only [rowOf, callOf, hrows, hcalls, hpf] at hst' ⊢
      obtain ⟨u1, u2, u3, u4⟩ := inv.unseen d hd hst'
      exact ⟨u1, u2, fun m hm => u3 m (hlt_sub m hm).1, u4⟩
    · simpa [rowOf, callOf, hrows, hcalls] using inv.calling
    · intro m hm; simp only [rowOf, hrows]; exact inv.late_dispatched m (hlt_sub m hm).1
    · intro m hm
      have ⟨hm1, hm2⟩ := hlt_sub m hm
      rw [hrec_eq m.cmd, if_neg hm2]
      exact inv.late_none m hm1
    · simpa [callOf, hrows, hcalls] using inv.silent
    · intro d hd
      rw [hrows] at hd; simp only [rowOf, callOf, hrows, hcalls, hpf]
      have hrs := inv.reply_sound d hd
      have hlog_eq : res.state.host.log = s.host.log := by rw [hh]
      rw [hlog_eq, hrec_eq d]
      by_cases hdc : d = c
      · subst hdc
        simp only [ite_true]
        rcases hrs with h1 | h2 | ⟨_, _, _, hcl'⟩ | h4 | h5
        · exact Or.inl h1
        · exact Or.inr (Or.inl h2)
        · rw [hnone] at hcl'; simp at hcl'
        · exact Or.inr (Or.inr (Or.inr (Or.inl h4)))
        · exact Or.inr (Or.inr (Or.inr (Or.inr h5)))
      · simp only [hdc, ite_false]; exact hrs
    · intro d hd
      rw [hrows] at hd; simp only [rowOf, callOf, hrows, hcalls, hpf]
      obtain ⟨s1, s2⟩ := inv.settled_sound d hd
      exact ⟨s1, fun hs => ⟨(s2 hs).1, (s2 hs).2.1, fun m hm => (s2 hs).2.2 m (hlt_sub m hm).1⟩⟩
    · intro d hd hp
      rw [hrows] at hd; rw [hpf] at hp; simp only [rowOf, hrows]
      have hph := inv.performed_hist d hd hp
      have hlog_eq : res.state.host.log = s.host.log := by rw [hh]
      rw [hlog_eq, hrec_eq d]
      by_cases hdc : d = c
      · subst hdc; simp only [ite_true]; rw [hnone] at hph; grind
      · simp only [hdc, ite_false]; exact hph
    · intro d hd hcm
      rw [hrows] at hd; rw [hpf]; rw [hrec_eq d] at hcm
      by_cases hdc : d = c
      · subst hdc; simp only [ite_true] at hcm; grind
      · simp only [hdc, ite_false] at hcm; exact inv.host_committed d hd hcm
    · simpa [Submits, commandOf, hsc, hrows, hh, hpf] using inv.host_born
    · simpa [Submits, commandOf, hsc, hrows, hh, hst, hpf] using inv.starts_born
    · simpa [hh, hst, hcf] using inv.counts_nonneg
    · simpa [hh, hst, hcf] using inv.starts_le
    · simpa [hh, hst, hcf] using inv.runnable_budget
    · simpa [Submits, commandOf, rowOf, hsc, hrows, hh, hcf] using inv.unconfirmed_current
    · intro b hb; rw [hbks] at hb
      simpa [hsc, hrows, hh, hpf] using inv.backups_ok b hb
    · simpa [HeldQueue, heldRuns, runOf, hh] using inv.held_queue
    · rw [hdf, inv.no_defied]
    · rcases hrep with ⟨hr1, rfl⟩ | ⟨hr2, _⟩
      · right; left
        have ⟨hc1, hc2⟩ := hcl rfl
        exact ⟨hr1, by rw [hpf]; exact hc2, by simp [rowOf, hrows, hh, hc1], by rw [hrec_eq c]; simp⟩
      · right; right; left; exact hr2
  · -- Case 3: 首次提交 c
    have hrec_dom : ∀ d, d ∈ res.state.host.receipts ↔ d ∈ s.rows := by
      intro d; rw [hrec]; have := inv.dom_receipts d; grind
    have hrec_eq : ∀ d, receiptOf res.state.host d = if d = c then "committed" else receiptOf s.host d := by
      intro d; rw [receiptOf, hrec]; by_cases hdc : d = c
      · subst hdc; simp
      · simp [receiptOf, Map.get_put_of_ne _ (Ne.symm hdc), hdc]
    have hlt_sub : ∀ m ∈ res.state.late, m ∈ s.late ∧ m.cmd ≠ c := by
      intro m hm; rw [hlt] at hm; simpa using hm
    have hperf_iff : ∀ d, d ∈ res.state.performed ↔ d ∈ s.performed ∨ d = c := by
      intro d; rw [hpf]; simp
    refine ⟨⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩, ?_⟩
    · simpa [Submits, commandOf, hsc, hrows] using inv.uniq_submit
    · simpa [commandOf, hsc, hrows] using inv.cmd_valid
    · intro d hd hk; rw [hrows] at hd; exact (hruns _).mpr (inv.submit_task d hd (by simpa [commandOf, hsc] using hk))
    · rw [hlog, hlogs]; exact inv.log_eq
    · simpa [hcalls, hrows] using inv.dom_calls
    · intro d; rw [hrows]; exact hrec_dom d
    · intro r; rw [hst, hruns]; exact inv.dom_starts r
    · intro r; rw [hcf, hruns]; exact inv.dom_confirms r
    · intro m hm; rw [hrows]; exact inv.late_dom m (hlt_sub m hm).1
    · simpa [hmb, hrows] using inv.mailbox_dom
    · exact hro_dom
    · intro d hd; rw [hrows] at hd; rw [hrec_eq d]
      by_cases hdc : d = c
      · rw [if_pos hdc]; simp [ReceiptKind]
      · rw [if_neg hdc]; exact inv.receipt_kind d hd
    · intro d hd; rw [hrows] at hd; simp only [rowOf, hrows, hlog]; exact inv.dispatched_bounds d hd
    · intro d hd hst'
      rw [hrows] at hd; simp only [rowOf, callOf, hrows, hcalls] at hst' ⊢
      have hdc : d ≠ c := by rintro rfl; grind
      obtain ⟨u1, u2, u3, u4⟩ := inv.unseen d hd hst'
      exact ⟨u1, u2, fun m hm => u3 m (hlt_sub m hm).1, by rw [hperf_iff]; grind⟩
    · simpa [rowOf, callOf, hrows, hcalls] using inv.calling
    · intro m hm; simp only [rowOf, hrows]; exact inv.late_dispatched m (hlt_sub m hm).1
    · intro m hm
      have ⟨hm1, hm2⟩ := hlt_sub m hm
      rw [hrec_eq m.cmd, if_neg hm2]
      exact inv.late_none m hm1
    · simpa [callOf, hrows, hcalls] using inv.silent
    · intro d hd
      rw [hrows] at hd; simp only [rowOf, callOf, hrows, hcalls, hlog]
      have hrs := inv.reply_sound d hd
      rw [hrec_eq d]
      by_cases hdc : d = c
      · subst hdc
        simp only [ite_true]
        rcases hrs with h1 | ⟨h2, hp⟩ | ⟨_, _, _, hcl'⟩ | h4 | h5
        · exact Or.inl h1
        · exact Or.inr (Or.inl ⟨h2, (hperf_iff d).mpr (Or.inl hp)⟩)
        · rw [hnone] at hcl'; simp at hcl'
        · exact Or.inr (Or.inr (Or.inr (Or.inl h4)))
        · exact Or.inr (Or.inr (Or.inr (Or.inr h5)))
      · simp only [hdc, ite_false]
        rcases hrs with h1 | ⟨h2, hp⟩ | ⟨h3, hnp, hd1, hcl1⟩ | h4 | h5
        · exact Or.inl h1
        · exact Or.inr (Or.inl ⟨h2, (hperf_iff d).mpr (Or.inl hp)⟩)
        · exact Or.inr (Or.inr (Or.inl ⟨h3, by rw [hperf_iff]; grind, hd1, hcl1⟩))
        · exact Or.inr (Or.inr (Or.inr (Or.inl h4)))
        · exact Or.inr (Or.inr (Or.inr (Or.inr h5)))
    · intro d hd
      rw [hrows] at hd; simp only [rowOf, callOf, hrows, hcalls]
      obtain ⟨s1, s2⟩ := inv.settled_sound d hd
      refine ⟨fun hcm => (hperf_iff d).mpr (Or.inl (s1 hcm)), fun hs => ?_⟩
      have hdc : d ≠ c := by rintro rfl; grind
      exact ⟨by rw [hperf_iff]; grind, (s2 hs).2.1, fun m hm => (s2 hs).2.2 m (hlt_sub m hm).1⟩
    · intro d hd hp
      rw [hrows] at hd; rw [hperf_iff] at hp; simp only [rowOf, hrows, hlog]
      rcases hp with hp | rfl
      · have hph := inv.performed_hist d hd hp
        rw [hrec_eq d]
        by_cases hdc : d = c
        · subst hdc; simp only [ite_true]; exact ⟨hdisp, Or.inl trivial⟩
        · simp only [hdc, ite_false]; exact hph
      · rw [hrec_eq d]; simp only [ite_true]; exact ⟨hdisp, Or.inl trivial⟩
    · intro d hd hcm
      rw [hrows] at hd; rw [hperf_iff]; rw [hrec_eq d] at hcm
      by_cases hdc : d = c
      · exact Or.inr hdc
      · simp only [hdc, ite_false] at hcm; exact Or.inl (inv.host_committed d hd hcm)
    · intro r hr hne
      obtain ⟨ho, d, hd, hp⟩ := hborn r hr hne
      exact ⟨ho, d, by simpa [Submits, commandOf, hsc, hrows] using hd, (hperf_iff d).mpr hp⟩
    · intro r hr hpos
      rw [hst] at hpos
      obtain ⟨d, hd, hp⟩ := inv.starts_born r ((hruns r).mp hr) hpos
      exact ⟨d, by simpa [Submits, commandOf, hsc, hrows] using hd, (hperf_iff d).mpr (Or.inl hp)⟩
    · intro r hr; rw [hst, hcf]; exact inv.counts_nonneg r ((hruns r).mp hr)
    · intro r hr; rw [hst, hcf]; exact inv.starts_le r ((hruns r).mp hr)
    · intro r hr hst'; rw [hst, hcf]; exact hbud r hr hst'
    · intro r hr hst' hc0
      rw [hcf] at hc0
      obtain ⟨p, hp, hdp⟩ := hunconf r hr hst' hc0
      exact ⟨p, by simpa [Submits, commandOf, hsc, hrows] using hp, by simp [rowOf, hrows, hlog, hdp]⟩
    · intro b hb; rw [hbks] at hb
      rw [hsc, hrows]
      exact (inv.backups_ok b hb).mono (fun _ => Iff.rfl) hruns (fun d hd => (hperf_iff d).mpr (Or.inl hd))
    · exact hhq
    · exact hdf
    · left; exact ⟨hrep, (hperf_iff c).mpr (Or.inr rfl)⟩

theorem Inv.initial {chosen : Scenario}
    (huniq : ∀ p ∈ chosen.commands, ∀ q ∈ chosen.commands,
      (Map.get chosen.commands p).kind = "submit" → (Map.get chosen.commands q).kind = "submit" →
      (Map.get chosen.commands p).task = (Map.get chosen.commands q).task → p = q)
    (hvalid : ∀ c ∈ chosen.commands,
      ((Map.get chosen.commands c).kind = "create" ∨ (Map.get chosen.commands c).kind = "submit" ∨
        (Map.get chosen.commands c).kind = "stop") ∧
      ((Map.get chosen.commands c).kind = "submit" → (Map.get chosen.commands c).task ≠ "")) :
    Inv (initialState chosen) := by
  have hrow_dom : ∀ c, c ∈ (initialState chosen).rows ↔ c ∈ chosen.commands := by
    intro c; simp [initialState]
  have hruns_dom : ∀ r, r ∈ (initialState chosen).host.runs ↔
      r ∈ Set.exclude (Set.map (Map.keys chosen.commands) fun c => (Map.get chosen.commands c).task) (Set.ofList [""]) := by
    intro r; simp [initialState]
  have hrow_eq : ∀ c ∈ chosen.commands, rowOf (initialState chosen) c = NO_ROW := by
    intro c hc
    have hck : c ∈ Map.keys chosen.commands := by simpa using hc
    simp [rowOf, initialState, Map.get_mapBy _ hck]
  have hcall_eq : ∀ c ∈ chosen.commands, callOf (initialState chosen) c = NO_CALL := by
    intro c hc
    have hck : c ∈ Map.keys chosen.commands := by simpa using hc
    simp [callOf, initialState, Map.get_mapBy _ hck]
  have hrec_eq : ∀ c ∈ chosen.commands, receiptOf (initialState chosen).host c = "none" := by
    intro c hc
    have hck : c ∈ Map.keys chosen.commands := by simpa using hc
    simp [receiptOf, initialState, Map.get_mapBy _ hck]
  have hrun_eq : ∀ r ∈ (initialState chosen).host.runs, runOf (initialState chosen).host r = "none" := by
    intro r hr; rw [hruns_dom] at hr; simp [runOf, initialState, Map.get_mapBy _ hr]
  have hst_eq : ∀ r ∈ (initialState chosen).host.runs, Map.get (initialState chosen).starts r = 0 := by
    intro r hr; rw [hruns_dom] at hr; simp [initialState, Map.get_mapBy _ hr]
  have hcf_eq : ∀ r ∈ (initialState chosen).host.runs, Map.get (initialState chosen).confirms r = 0 := by
    intro r hr; rw [hruns_dom] at hr; simp [initialState, Map.get_mapBy _ hr]
  refine ⟨?_, ?_, ?_, by simp [initialState], ?_, ?_, ?_, ?_, by simp [initialState], by simp [initialState],
    by simp [initialState], ?_, ?_, ?_, ?_, by simp [initialState], by simp [initialState], ?_, ?_, ?_,
    by simp [initialState], ?_, ?_, ?_, ?_, ?_, ?_, ?_, by simp [initialState], ?_, by simp [initialState]⟩
  · intro p q r ⟨hp, hpk, hpt⟩ ⟨hq, hqk, hqt⟩
    exact huniq p ((hrow_dom p).mp hp) q ((hrow_dom q).mp hq) hpk hqk (hpt.trans hqt.symm)
  · intro c hc; exact (hvalid c ((hrow_dom c).mp hc)).1
  · intro c hc hk
    have hc' := (hrow_dom c).mp hc
    have hne := (hvalid c hc').2 hk
    rw [hruns_dom]
    simp only [Set.mem_exclude, Set.mem_map, Map.mem_keys, Set.mem_ofList, _root_.List.mem_singleton]
    exact ⟨⟨c, hc', rfl⟩, hne⟩
  · intro c; simp [initialState]
  · intro c; simp [initialState]
  · intro r; simp [initialState]
  · intro r; simp [initialState]
  · intro c hc; left; exact hrec_eq c ((hrow_dom c).mp hc)
  · intro c hc; rw [hrow_eq c ((hrow_dom c).mp hc)]; simp [NO_ROW, initialState]
  · intro c hc _
    have hc' := (hrow_dom c).mp hc
    rw [hrow_eq c hc', hcall_eq c hc']; simp [NO_ROW, NO_CALL, initialState]
  · intro c hc hop; rw [hcall_eq c ((hrow_dom c).mp hc)] at hop; simp [NO_CALL] at hop
  · intro c hc _; rw [hcall_eq c ((hrow_dom c).mp hc)]; rfl
  · intro c hc; left; rw [hcall_eq c ((hrow_dom c).mp hc)]; rfl
  · intro c hc; rw [hrow_eq c ((hrow_dom c).mp hc)]; simp [NO_ROW]
  · intro c hc hcm; rw [hrec_eq c ((hrow_dom c).mp hc)] at hcm; simp at hcm
  · intro r hr hne; exact absurd (hrun_eq r hr) hne
  · intro r hr hpos; rw [hst_eq r hr] at hpos; omega
  · intro r hr; rw [hst_eq r hr, hcf_eq r hr]; omega
  · intro r hr; rw [hst_eq r hr, hcf_eq r hr]; omega
  · intro r hr hst; rw [hrun_eq r hr] at hst; grind
  · intro r hr hst; rw [hrun_eq r hr] at hst; grind
  · rintro ⟨r, hr, hq⟩; rw [hrun_eq r hr] at hq; simp at hq

set_option maxHeartbeats 6000000 in
theorem reachable_inv : ∀ {SCENARIOS} (th : Theory SCENARIOS) s,
    (relationalTransitionSystem SCENARIOS).reachable th s → Inv s.s := by
  refine reachable_induction (fun _ s => Inv s.s) (fun _ _ _ h => ?_) (fun _ s _ _ inv h => ?_)
  · cases h with
    | init chosen _ huniq hvalid =>
      refine Inv.initial (fun p hp q hq hpk hqk hpt => ?_) (fun c hc => ?_)
      · simp only [Set.forall_eq_true, Map.mem_keys, Bool.and_eq_true, Bool.or_eq_true,
          Bool.not_eq_true', decide_eq_true_eq] at huniq
        grind
      · simp only [Set.forall_eq_true, Map.mem_keys, Bool.and_eq_true] at hvalid
        have := hvalid c hc
        grind
  cases h
  case Submit c hc habs =>
    have hc' : c ∈ s.s.rows := by simpa using hc
    have habs' : (rowOf s.s c).status = "absent" := by simpa [rowOf] using habs
    have hu := inv.unseen c hc' (Or.inl habs')
    unfold recoveryProtocol.submit
    dsimp only
    let reg : State_ := { s.s with
      mailbox := s.s.mailbox ++ [c],
      rows := Map.put s.s.rows c { status := "pending", view := Map.get s.s.views (commandOf s.s c).client, dispatched := 0 } }
    have hrow_dom : ∀ d, d ∈ reg.rows ↔ d ∈ s.s.rows := by intro d; simp only [reg]; grind
    have hsub : ∀ p r, Submits reg p r ↔ Submits s.s p r := by
      intro p r; simp only [Submits, commandOf]; rw [hrow_dom]
    have hdisp_eq : ∀ d, (rowOf reg d).dispatched = (rowOf s.s d).dispatched := by
      intro d; by_cases hdc : d = c
      · subst hdc; simp [rowOf, reg, hu.1]
      · simp [rowOf, reg, Map.get_put_of_ne _ (Ne.symm hdc)]
    have hinv_reg : Inv reg := by
      refine ⟨?_, ?_, ?_, inv.log_eq, ?_, ?_, inv.dom_starts, inv.dom_confirms, ?_, ?_, inv.order_dom, ?_, ?_, ?_, ?_, ?_, inv.late_none, ?_, ?_, ?_, ?_, ?_, ?_, ?_, inv.counts_nonneg, inv.starts_le, inv.runnable_budget, ?_, ?_, inv.held_queue, inv.no_defied⟩
      · intro p q r hp hq; exact inv.uniq_submit p q r ((hsub p r).mp hp) ((hsub q r).mp hq)
      · intro d hd; exact inv.cmd_valid d ((hrow_dom d).mp hd)
      · intro d hd; exact inv.submit_task d ((hrow_dom d).mp hd)
      · intro d; rw [inv.dom_calls, hrow_dom]
      · intro d; rw [inv.dom_receipts, hrow_dom]
      · intro m hm; exact (hrow_dom m.cmd).mpr (inv.late_dom m hm)
      · intro d hd
        simp only [reg, _root_.List.mem_append, _root_.List.mem_singleton] at hd
        rcases hd with hd | rfl
        · exact (hrow_dom d).mpr (inv.mailbox_dom d hd)
        · exact (hrow_dom _).mpr hc'
      · intro d hd; exact inv.receipt_kind d ((hrow_dom d).mp hd)
      · intro d hd; rw [hdisp_eq]; exact inv.dispatched_bounds d ((hrow_dom d).mp hd)
      · intro d hd hst
        have hd' := (hrow_dom d).mp hd
        by_cases hdc : d = c
        · subst hdc; simp only [rowOf, callOf, reg, Map.get_put_self]; exact ⟨trivial, hu.2.1, hu.2.2.1, hu.2.2.2⟩
        · simp only [rowOf, callOf, reg, Map.get_put_of_ne _ (Ne.symm hdc)] at hst ⊢
          exact inv.unseen d hd' hst
      · intro d hd hop
        have hd' := (hrow_dom d).mp hd
        by_cases hdc : d = c
        · subst hdc; exact absurd hu.2.1 hop
        · simp only [rowOf, callOf, reg, Map.get_put_of_ne _ (Ne.symm hdc)] at hop ⊢
          exact inv.calling d hd' hop
      · intro m hm; rw [hdisp_eq]; exact inv.late_dispatched m hm
      · intro d hd; exact inv.silent d ((hrow_dom d).mp hd)
      · intro d hd; rw [hdisp_eq]; exact inv.reply_sound d ((hrow_dom d).mp hd)
      · intro d hd
        have hd' := (hrow_dom d).mp hd
        by_cases hdc : d = c
        · subst hdc; simp [rowOf, reg]
        · simp only [rowOf, callOf, reg, Map.get_put_of_ne _ (Ne.symm hdc)]
          exact inv.settled_sound d hd'
      · intro d hd hp; rw [hdisp_eq]; exact inv.performed_hist d ((hrow_dom d).mp hd) hp
      · intro d hd; exact inv.host_committed d ((hrow_dom d).mp hd)
      · intro r hr hne
        obtain ⟨ho, d, hd, hp⟩ := inv.host_born r hr hne
        exact ⟨ho, d, (hsub d r).mpr hd, hp⟩
      · intro r hr hpos
        obtain ⟨d, hd, hp⟩ := inv.starts_born r hr hpos
        exact ⟨d, (hsub d r).mpr hd, hp⟩
      · intro r hr hst hconf
        obtain ⟨p, hp, hdisp⟩ := inv.unconfirmed_current r hr hst hconf
        exact ⟨p, (hsub p r).mpr hp, by rw [hdisp_eq]; exact hdisp⟩
      · intro b hb; exact (inv.backups_ok b hb).mono hrow_dom (fun _ => Iff.rfl) (fun _ h => h)
    split
    · exact hinv_reg.call_pres ((hrow_dom c).mpr hc') (by decide) (Or.inl (by simp [rowOf, reg]))
    · exact hinv_reg
  case Cancel c hc hpend =>
    have hc' : c ∈ s.s.rows := by simpa using hc
    have hp' : (rowOf s.s c).status = "pending" := by simpa [rowOf] using hpend
    have hu := inv.unseen c hc' (Or.inr (Or.inl hp'))
    exact inv.settle_pres hc' (Or.inr (Or.inl ⟨Or.inr (Or.inr rfl), hu.2.2.2, hu.2.2.1⟩)) (fun _ => hu.1)
  case Connect _ =>
    have inv1 := inv.loseConnection_pres
    have inv2 : Inv { loseConnection s.s with online := true, connects := s.s.connects - 1 } :=
      ⟨inv1.uniq_submit, inv1.cmd_valid, inv1.submit_task, inv1.log_eq, inv1.dom_calls, inv1.dom_receipts,
       inv1.dom_starts, inv1.dom_confirms, inv1.late_dom, inv1.mailbox_dom, inv1.order_dom, inv1.receipt_kind,
       inv1.dispatched_bounds, inv1.unseen, inv1.calling, inv1.late_dispatched, inv1.late_none, inv1.silent,
       inv1.reply_sound, inv1.settled_sound, inv1.performed_hist, inv1.host_committed, inv1.host_born,
       inv1.starts_born, inv1.counts_nonneg, inv1.starts_le, inv1.runnable_budget, inv1.unconfirmed_current,
       inv1.backups_ok, inv1.held_queue, inv1.no_defied⟩
    exact inv2.dispatchReady_pres true
  case Disconnect _ => exact inv.loseConnection_pres
  case Sync _ _ _ _ =>
    exact ⟨inv.uniq_submit, inv.cmd_valid, inv.submit_task, inv.log_eq, inv.dom_calls, inv.dom_receipts,
     inv.dom_starts, inv.dom_confirms, inv.late_dom, inv.mailbox_dom, inv.order_dom, inv.receipt_kind,
     inv.dispatched_bounds, inv.unseen, inv.calling, inv.late_dispatched, inv.late_none, inv.silent,
     inv.reply_sound, inv.settled_sound, inv.performed_hist, inv.host_committed, inv.host_born,
     inv.starts_born, inv.counts_nonneg, inv.starts_le, inv.runnable_budget, inv.unconfirmed_current,
     inv.backups_ok, inv.held_queue, inv.no_defied⟩
  case HostHandles c hc hop hrep =>
    have hc' : c ∈ s.s.rows := (inv.dom_calls c).mp (by simpa using hc)
    have hcal := inv.calling c hc' hop
    have hns : (rowOf s.s c).status ≠ "expired" ∧ (rowOf s.s c).status ≠ "rejected" ∧
        (rowOf s.s c).status ≠ "cancelled" ∧ (rowOf s.s c).status ≠ "absent" ∧ (rowOf s.s c).status ≠ "pending" := by
      rw [hcal.1]; decide
    have ⟨inv1, hrep1⟩ := inv.handle_pres (op := (Map.get s.s.calls c).op) hc' hcal.2 hns
    generalize hd : recoveryProtocol.handle s.s c (Map.get s.s.calls c).op = done at inv1 hrep1 ⊢
    have hcalls_eq : done.state.calls = s.s.calls := by rw [← hd]; simp [recoveryProtocol.handle]
    have hrows_eq : done.state.rows = s.s.rows := by rw [← hd]; simp [recoveryProtocol.handle]
    refine ⟨inv1.uniq_submit, inv1.cmd_valid, inv1.submit_task, inv1.log_eq, ?_, inv1.dom_receipts,
      inv1.dom_starts, inv1.dom_confirms, inv1.late_dom, inv1.mailbox_dom, inv1.order_dom, inv1.receipt_kind,
      inv1.dispatched_bounds, ?_, ?_, inv1.late_dispatched, inv1.late_none, ?_, ?_, ?_, inv1.performed_hist,
      inv1.host_committed, inv1.host_born, inv1.starts_born, inv1.counts_nonneg, inv1.starts_le,
      inv1.runnable_budget, inv1.unconfirmed_current, inv1.backups_ok, inv1.held_queue, inv1.no_defied⟩
    · intro d; have := inv1.dom_calls d; rw [hcalls_eq] at this; grind
    · intro d hd' hst
      by_cases hdc : d = c
      · subst hdc; simp only [rowOf, hrows_eq] at hst; rw [hcal.1] at hst; grind
      · have hu := inv1.unseen d hd' hst
        simp only [callOf, Map.get_put_of_ne _ (Ne.symm hdc), ← hcalls_eq]; exact hu
    · intro d hd' hop'
      by_cases hdc : d = c
      · subst hdc; simpa [rowOf, hrows_eq] using hcal
      · simp only [callOf, Map.get_put_of_ne _ (Ne.symm hdc), ← hcalls_eq] at hop'
        exact inv1.calling d hd' hop'
    · intro d hd' hnone
      by_cases hdc : d = c
      · subst hdc; simp only [callOf, Map.get_put_self] at hnone; exact absurd hnone hop
      · simp only [callOf, Map.get_put_of_ne _ (Ne.symm hdc), ← hcalls_eq] at hnone ⊢
        exact inv1.silent d hd' hnone
    · intro d hd'
      by_cases hdc : d = c
      · subst hdc; right; simpa [callOf, Map.get_put_self] using hrep1
      · simp only [callOf, Map.get_put_of_ne _ (Ne.symm hdc), ← hcalls_eq]
        exact inv1.reply_sound d hd'
    · intro d hd'
      by_cases hdc : d = c
      · subst hdc; simp only [rowOf, hrows_eq, hcal.1]; grind
      · simp only [callOf, Map.get_put_of_ne _ (Ne.symm hdc), ← hcalls_eq]
        exact inv1.settled_sound d hd'
  case HostHandlesLate m hm =>
    have hcmd : m.cmd ∈ s.s.rows := inv.late_dom m hm
    have hdisp : 0 < (rowOf s.s m.cmd).dispatched := inv.late_dispatched m hm
    have hns : (rowOf s.s m.cmd).status ≠ "expired" ∧ (rowOf s.s m.cmd).status ≠ "rejected" ∧
        (rowOf s.s m.cmd).status ≠ "cancelled" ∧ (rowOf s.s m.cmd).status ≠ "absent" ∧ (rowOf s.s m.cmd).status ≠ "pending" := by
      have hu := inv.unseen m.cmd hcmd
      have hs := (inv.settled_sound m.cmd hcmd).2
      grind
    have inv1 := (inv.handle_pres (op := m.op) hcmd hdisp hns).1
    generalize recoveryProtocol.handle s.s m.cmd m.op = done at inv1 ⊢
    have hsub : ∀ x ∈ Set.exclude done.state.late (Set.ofList [m]), x ∈ done.state.late := by
      intro x hx; simp at hx; exact hx.1
    refine ⟨inv1.uniq_submit, inv1.cmd_valid, inv1.submit_task, inv1.log_eq, inv1.dom_calls, inv1.dom_receipts,
      inv1.dom_starts, inv1.dom_confirms, fun x hx => inv1.late_dom x (hsub x hx), inv1.mailbox_dom, inv1.order_dom,
      inv1.receipt_kind, inv1.dispatched_bounds,
      fun d hd hst => by
        obtain ⟨u1, u2, u3, u4⟩ := inv1.unseen d hd hst
        exact ⟨u1, u2, fun x hx => u3 x (hsub x hx), u4⟩,
      inv1.calling, fun x hx => inv1.late_dispatched x (hsub x hx), fun x hx => inv1.late_none x (hsub x hx),
      inv1.silent, inv1.reply_sound,
      fun d hd => ⟨(inv1.settled_sound d hd).1, fun hs => ⟨((inv1.settled_sound d hd).2 hs).1,
        ((inv1.settled_sound d hd).2 hs).2.1, fun x hx => ((inv1.settled_sound d hd).2 hs).2.2 x (hsub x hx)⟩⟩,
      inv1.performed_hist, inv1.host_committed, inv1.host_born, inv1.starts_born, inv1.counts_nonneg,
      inv1.starts_le, inv1.runnable_budget, inv1.unconfirmed_current, inv1.backups_ok, inv1.held_queue, inv1.no_defied⟩
  case GatewayReceives c hc hrep =>
    have hc' : c ∈ s.s.rows := (inv.dom_calls c).mp (by simpa using hc)
    have hop : (callOf s.s c).op ≠ "none" := fun h0 => hrep (inv.silent c hc' h0)
    have hcal := inv.calling c hc' hop
    split
    case isTrue hcl => exact inv.call_pres hc' (by decide) (Or.inr (Or.inl hcal.1))
    case isFalse hncl =>
      have hrs := inv.reply_sound c hc'
      have hok : ((callOf s.s c).reply = "committed" ∧ c ∈ s.s.performed) ∨
          (((callOf s.s c).reply = "expired" ∨ (callOf s.s c).reply = "rejected" ∨ (callOf s.s c).reply = "cancelled") ∧
            c ∉ s.s.performed ∧ (∀ m ∈ s.s.late, m.cmd ≠ c)) ∨
          (callOf s.s c).reply = "indeterminate" := by
        rcases hrs with h1 | h2 | ⟨h3, hnp, _, hrec⟩ | h4 | h5
        · exact absurd h1 hrep
        · exact Or.inl h2
        · right; left
          refine ⟨by grind, hnp, fun m hm hEq => ?_⟩
          have := inv.late_none m hm
          rw [hEq, hrec] at this; simp at this
        · exact Or.inr (Or.inr h4)
        · exact absurd h5 (by simpa [callOf] using hncl)
      have hncanc : (callOf s.s c).reply ≠ "cancelled" := by rcases hrs with _ | _ | _ | _ | _ <;> grind
      exact inv.settle_pres hc' hok (fun h => absurd h hncanc)
  case Backup _ _ =>
    refine ⟨inv.uniq_submit, inv.cmd_valid, inv.submit_task, inv.log_eq, inv.dom_calls, inv.dom_receipts,
      inv.dom_starts, inv.dom_confirms, inv.late_dom, inv.mailbox_dom, inv.order_dom, inv.receipt_kind,
      inv.dispatched_bounds, inv.unseen, inv.calling, inv.late_dispatched, inv.late_none, inv.silent,
      inv.reply_sound, inv.settled_sound, inv.performed_hist, inv.host_committed, inv.host_born,
      inv.starts_born, inv.counts_nonneg, inv.starts_le, inv.runnable_budget, inv.unconfirmed_current,
      ?_, inv.held_queue, inv.no_defied⟩
    intro b hb
    simp only [_root_.List.mem_append, _root_.List.mem_singleton] at hb
    rcases hb with hb | rfl
    · exact inv.backups_ok b hb
    · exact ⟨inv.dom_receipts, fun _ => Iff.rfl, inv.order_dom, inv.receipt_kind, inv.host_committed,
        fun r hr hne => by
          obtain ⟨ho, c, hc, hp⟩ := inv.host_born r hr hne
          exact ⟨ho, c, hc.1, hc.2.1, hc.2.2, hp⟩⟩
  case Restore i hi _ =>
    have inv1 := inv.loseConnection_pres
    have hi_mem : Quint.List.nth s.s.backups i ∈ s.s.backups := by
      simp only [List.mem_indices] at hi
      have hlen : Quint.List.length s.s.backups = (s.s.backups.length : Int) := rfl
      rw [hlen] at hi
      have hi' : i.toNat < s.s.backups.length := by omega
      simp only [List.nth_eq, show ¬ i < 0 by omega, ite_false, _root_.List.getElem?_eq_getElem hi', Option.getD_some]
      exact _root_.List.getElem_mem hi'
    let b := Quint.List.nth s.s.backups i
    have hbok := inv1.backups_ok b hi_mem
    let h' := bootstrap b (s.s.logs + 1)
    have hdom_runs : ∀ r, r ∈ h'.runs ↔ r ∈ s.s.host.runs := by
      intro r; simp only [h', bootstrap, Map.mem_mapBy, Map.mem_keys]; exact hbok.dom_runs r
    have hrun_eq : ∀ r ∈ b.runs, runOf h' r =
        if isActive (runOf b r) = true then "heldAttempt"
        else if runOf b r = "queued" then "heldQueued"
        else runOf b r := by
      intro r hr
      have hrk : r ∈ Map.keys b.runs := by simpa using hr
      simp [h', runOf, bootstrap, Map.get_mapBy _ hrk]
    have hno_qpr : ∀ r ∈ h'.runs, runOf h' r ≠ "queued" ∧ runOf h' r ≠ "pending" ∧ runOf h' r ≠ "running" := by
      intro r hr
      have hrb : r ∈ b.runs := (hbok.dom_runs r).mpr ((hdom_runs r).mp hr)
      rw [hrun_eq r hrb]
      split
      · decide
      · split
        · decide
        · rename_i hna hnq; grind
    have hlog_eq : h'.log = s.s.logs + 1 := rfl
    have hlogs_pos : 1 ≤ s.s.logs := inv1.log_eq.2
    have hlog_old : (loseConnection s.s).host.log = s.s.logs := inv1.log_eq.1
    have hcall_none : ∀ c ∈ (loseConnection s.s).rows, callOf (loseConnection s.s) c = NO_CALL := by
      intro c hc
      have hcs : c ∈ s.s.rows := by simpa [loseConnection] using hc
      have hck : c ∈ Map.keys s.s.calls := by simpa [inv.dom_calls] using hcs
      simp [callOf, loseConnection, Map.get_mapBy _ hck]
    refine ⟨inv1.uniq_submit, inv1.cmd_valid, fun c hc hk => (hdom_runs _).mpr (inv1.submit_task c hc hk),
      ⟨hlog_eq, by dsimp only; omega⟩,
      inv1.dom_calls, hbok.dom_receipts,
      fun r => (inv1.dom_starts r).trans (hdom_runs r).symm,
      fun r => (inv1.dom_confirms r).trans (hdom_runs r).symm,
      by simp, inv1.mailbox_dom,
      fun r hr => (hdom_runs r).mpr ((hbok.dom_runs r).mp (hbok.order_dom r hr)),
      hbok.receipt_kind,
      fun c hc => by have := inv1.dispatched_bounds c hc; rw [hlog_old] at this; rw [hlog_eq]; simp only [rowOf] at this ⊢; omega,
      fun c hc hst => by
        obtain ⟨u1, u2, _, u4⟩ := inv1.unseen c hc hst; exact ⟨u1, u2, by simp, u4⟩,
      inv1.calling, by simp, by simp, inv1.silent,
      fun c hc => by left; rw [hcall_none c hc]; rfl,
      fun c hc => ⟨(inv1.settled_sound c hc).1, fun hs => ⟨((inv1.settled_sound c hc).2 hs).1,
        ((inv1.settled_sound c hc).2 hs).2.1, by simp⟩⟩,
      fun c hc hp => by
        have h1 := inv1.performed_hist c hc hp
        have h2 := inv1.dispatched_bounds c hc
        rw [hlog_old] at h2; rw [hlog_eq]
        exact ⟨h1.1, Or.inr (by simp only [rowOf] at h2 ⊢; omega)⟩,
      hbok.committed,
      fun r hr hne => by
        have hrb : r ∈ b.runs := (hbok.dom_runs r).mpr ((hdom_runs r).mp hr)
        have hne_b : runOf b r ≠ "none" := by
          rw [hrun_eq r hrb] at hne; intro h0; rw [h0] at hne; simp [isActive] at hne
        obtain ⟨ho, c, hc, hk, ht, hp⟩ := hbok.born r hrb hne_b
        exact ⟨ho, c, ⟨hc, hk, ht⟩, hp⟩,
      fun r hr hpos => inv1.starts_born r ((hdom_runs r).mp hr) hpos,
      fun r hr => inv1.counts_nonneg r ((hdom_runs r).mp hr),
      fun r hr => inv1.starts_le r ((hdom_runs r).mp hr),
      fun r hr hst => by have := hno_qpr r hr; grind,
      fun r hr hst => by have := hno_qpr r hr; grind,
      fun b' hb' => (inv1.backups_ok b' hb').mono (fun _ => Iff.rfl) hdom_runs (fun _ h => h),
      fun ⟨r, hr, hq⟩ => absurd hq (hno_qpr r hr).1,
      inv1.no_defied⟩
  case Work r hr hpend =>
    have hr' : r ∈ s.s.host.runs := by simpa using hr
    have hp' : runOf s.s.host r = "pending" := by simpa [runOf] using hpend
    have hbud := inv.runnable_budget r hr' (Or.inr hp')
    have hborn := inv.host_born r hr' (by rw [hp']; decide)
    have hdom_runs : ∀ x, x ∈ Map.put s.s.host.runs r "running" ↔ x ∈ s.s.host.runs := by intro x; grind
    have hrs : r ∈ s.s.starts := (inv.dom_starts r).mpr hr'
    have hdom_st : ∀ x, x ∈ Map.setBy s.s.starts r (fun n => n + 1) ↔ x ∈ s.s.starts := by
      intro x; simp only [Map.mem_setBy]; grind
    refine ⟨inv.uniq_submit, inv.cmd_valid, fun c hc hk => (hdom_runs _).mpr (inv.submit_task c hc hk),
      inv.log_eq, inv.dom_calls, inv.dom_receipts,
      fun x => (hdom_st x).trans ((inv.dom_starts x).trans (hdom_runs x).symm),
      fun x => (inv.dom_confirms x).trans (hdom_runs x).symm,
      inv.late_dom, inv.mailbox_dom, fun x hx => (hdom_runs x).mpr (inv.order_dom x hx),
      inv.receipt_kind, inv.dispatched_bounds, inv.unseen, inv.calling, inv.late_dispatched, inv.late_none,
      inv.silent, inv.reply_sound, inv.settled_sound, inv.performed_hist, inv.host_committed, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, inv.no_defied⟩
    · intro x hx hne
      by_cases hxr : x = r
      · subst hxr; exact hborn
      · simp only [runOf, Map.get_put_of_ne _ (Ne.symm hxr)] at hne
        exact inv.host_born x ((hdom_runs x).mp hx) hne
    · intro x hx hpos
      by_cases hxr : x = r
      · subst hxr; exact hborn.2
      · simp only [Map.get_setBy_of_ne _ (Ne.symm hxr)] at hpos
        exact inv.starts_born x ((hdom_runs x).mp hx) hpos
    · intro x hx
      have hx' := (hdom_runs x).mp hx
      have := inv.counts_nonneg x hx'
      by_cases hxr : x = r
      · subst hxr; simp only [Map.get_setBy_self]; omega
      · simp only [Map.get_setBy_of_ne _ (Ne.symm hxr)]; exact this
    · intro x hx
      have hx' := (hdom_runs x).mp hx
      by_cases hxr : x = r
      · subst hxr; simp only [Map.get_setBy_self]; omega
      · simp only [Map.get_setBy_of_ne _ (Ne.symm hxr)]; exact inv.starts_le x hx'
    · intro x hx hst
      by_cases hxr : x = r
      · subst hxr; simp [runOf] at hst
      · simp only [runOf, Map.get_put_of_ne _ (Ne.symm hxr)] at hst
        simp only [Map.get_setBy_of_ne _ (Ne.symm hxr)]
        exact inv.runnable_budget x ((hdom_runs x).mp hx) hst
    · intro x hx hst hc0
      by_cases hxr : x = r
      · subst hxr; exact inv.unconfirmed_current x hr' (Or.inr (Or.inl hp')) hc0
      · simp only [runOf, Map.get_put_of_ne _ (Ne.symm hxr)] at hst
        exact inv.unconfirmed_current x ((hdom_runs x).mp hx) hst hc0
    · intro b hb; exact (inv.backups_ok b hb).mono (fun _ => Iff.rfl) hdom_runs (fun _ h => h)
    · intro _; right; refine ⟨r, by simp [hr'], by simp [runOf, isActive]⟩
  case TurnFinished r outcome hr hout hst =>
    have hr' : r ∈ s.s.host.runs := by simpa using hr
    have hout' : outcome = "completed" ∨ outcome = "interrupted" := by simpa using hout
    have hr_ne_none : runOf s.s.host r ≠ "none" := by
      simp only [Set.mem_ofList, Bool.or_eq_true, decide_eq_true_eq] at hst; grind
    have hr_ord : r ∈ s.s.host.runOrder := (inv.host_born r hr' hr_ne_none).1
    obtain ⟨fl, frec, fro, fruns, fstep, fhq⟩ := finish_host_props s.s.host r outcome hr' inv.order_dom
      (fun x hx hne => (inv.host_born x hx hne).1) (by grind) hr_ord
    refine ⟨inv.uniq_submit, inv.cmd_valid, fun c hc hk => (fruns _).mpr (inv.submit_task c hc hk),
      ⟨fl.trans inv.log_eq.1, inv.log_eq.2⟩, inv.dom_calls, by simpa [frec] using inv.dom_receipts,
      fun x => (inv.dom_starts x).trans (fruns x).symm,
      fun x => (inv.dom_confirms x).trans (fruns x).symm,
      inv.late_dom, inv.mailbox_dom, fun x hx => (fruns x).mpr (inv.order_dom x (by rw [fro] at hx; exact hx)),
      by simpa [receiptOf, frec] using inv.receipt_kind,
      by simpa [fl] using inv.dispatched_bounds, inv.unseen, inv.calling, inv.late_dispatched,
      by simpa [receiptOf, frec] using inv.late_none, inv.silent,
      by simpa [receiptOf, fl, frec] using inv.reply_sound, inv.settled_sound,
      by simpa [receiptOf, fl, frec] using inv.performed_hist,
      by simpa [receiptOf, frec] using inv.host_committed, ?_,
      fun x hx hpos => inv.starts_born x ((fruns x).mp hx) hpos,
      fun x hx => inv.counts_nonneg x ((fruns x).mp hx),
      fun x hx => inv.starts_le x ((fruns x).mp hx), ?_, ?_, ?_, fhq, inv.no_defied⟩
    · intro x hx hne
      have hx' := (fruns x).mp hx
      rcases fstep x hx' with ⟨rfl, _⟩ | ⟨_, heq | ⟨hq, _⟩⟩
      · obtain ⟨ho, d, hd, hp⟩ := inv.host_born x hx' hr_ne_none; exact ⟨by rw [fro]; exact ho, d, hd, hp⟩
      · rw [heq] at hne; obtain ⟨ho, d, hd, hp⟩ := inv.host_born x hx' hne; exact ⟨by rw [fro]; exact ho, d, hd, hp⟩
      · obtain ⟨ho, d, hd, hp⟩ := inv.host_born x hx' (by rw [hq]; decide); exact ⟨by rw [fro]; exact ho, d, hd, hp⟩
    · intro x hx hst'
      have hx' := (fruns x).mp hx
      rcases fstep x hx' with ⟨rfl, heq⟩ | ⟨_, heq | ⟨hq, _⟩⟩
      · rw [heq] at hst'; grind
      · rw [heq] at hst'; exact inv.runnable_budget x hx' hst'
      · exact inv.runnable_budget x hx' (Or.inl hq)
    · intro x hx hst' hc0
      rw [fl]
      have hx' := (fruns x).mp hx
      rcases fstep x hx' with ⟨rfl, heq⟩ | ⟨_, heq | ⟨hq, _⟩⟩
      · rw [heq] at hst'; grind
      · rw [heq] at hst'; exact inv.unconfirmed_current x hx' hst' hc0
      · exact inv.unconfirmed_current x hx' (Or.inl hq) hc0
    · intro b hb; exact (inv.backups_ok b hb).mono (fun _ => Iff.rfl) fruns (fun _ h => h)
  case Look _ _ _ _ _ _ =>
    exact ⟨inv.uniq_submit, inv.cmd_valid, inv.submit_task, inv.log_eq, inv.dom_calls, inv.dom_receipts,
      inv.dom_starts, inv.dom_confirms, inv.late_dom, inv.mailbox_dom, inv.order_dom, inv.receipt_kind,
      inv.dispatched_bounds, inv.unseen, inv.calling, inv.late_dispatched, inv.late_none, inv.silent,
      inv.reply_sound, inv.settled_sound, inv.performed_hist, inv.host_committed, inv.host_born,
      inv.starts_born, inv.counts_nonneg, inv.starts_le, inv.runnable_budget, inv.unconfirmed_current,
      inv.backups_ok, inv.held_queue, inv.no_defied⟩
  case Confirm client _ _ _ _ =>
    split
    case isTrue =>
      exact ⟨inv.uniq_submit, inv.cmd_valid, inv.submit_task, inv.log_eq, inv.dom_calls, inv.dom_receipts,
        inv.dom_starts, inv.dom_confirms, inv.late_dom, inv.mailbox_dom, inv.order_dom, inv.receipt_kind,
        inv.dispatched_bounds, inv.unseen, inv.calling, inv.late_dispatched, inv.late_none, inv.silent,
        inv.reply_sound, inv.settled_sound, inv.performed_hist, inv.host_committed, inv.host_born,
        inv.starts_born, inv.counts_nonneg, inv.starts_le, inv.runnable_budget, inv.unconfirmed_current,
        inv.backups_ok, inv.held_queue, inv.no_defied⟩
    case isFalse =>
      let mid : Host := { s.s.host with runs := Map.mapBy (Map.keys s.s.host.runs) fun r =>
        let status := Map.get s.s.host.runs r
        if status = "heldQueued" then "queued" else if status = "heldAttempt" then "dropped" else status }
      let cf' := Map.mapBy (Map.keys s.s.confirms) fun r =>
        Map.get s.s.confirms r + if Map.get s.s.host.runs r = "heldQueued" then 1 else 0
      have hmid_dom : ∀ r, r ∈ mid.runs ↔ r ∈ s.s.host.runs := by intro r; simp [mid]
      have hcf_dom : ∀ r, r ∈ cf' ↔ r ∈ s.s.host.runs := by intro r; simp [cf', inv.dom_confirms]
      have hmid_get : ∀ r ∈ s.s.host.runs, runOf mid r =
          if runOf s.s.host r = "heldQueued" then "queued"
          else if runOf s.s.host r = "heldAttempt" then "dropped"
          else runOf s.s.host r := by
        intro r hr
        have hrk : r ∈ Map.keys s.s.host.runs := by simpa using hr
        simp [runOf, mid, Map.get_mapBy _ hrk]
      have hcf_get : ∀ r ∈ s.s.host.runs, Map.get cf' r =
          Map.get s.s.confirms r + if runOf s.s.host r = "heldQueued" then 1 else 0 := by
        intro r hr
        have hrk : r ∈ Map.keys s.s.confirms := by simpa [inv.dom_confirms] using hr
        simp [runOf, cf', Map.get_mapBy _ hrk]
      have hmid_ro_dom : ∀ r ∈ mid.runOrder, r ∈ mid.runs := by
        intro r hr; exact (hmid_dom r).mpr (inv.order_dom r hr)
      have hmid_ord : ∀ r ∈ mid.runs, runOf mid r = "queued" → r ∈ mid.runOrder := by
        intro r hr hq
        have hr' := (hmid_dom r).mp hr
        have hne : runOf s.s.host r ≠ "none" := by
          rw [hmid_get r hr'] at hq; intro h0; rw [h0] at hq; simp at hq
        exact (inv.host_born r hr' hne).1
      obtain ⟨pl, prec, pro, pruns, pstep⟩ := promote_preserves_host mid hmid_ro_dom
      have phq := promote_heldQueue mid hmid_ro_dom hmid_ord
      have hruns_iff : ∀ r, r ∈ (promote mid).runs ↔ r ∈ s.s.host.runs := fun r => (pruns r).trans (hmid_dom r)
      change Inv { s.s with scopes := Map.put s.s.scopes client NO_SCOPE, confirmations := s.s.confirmations - 1, host := promote mid, confirms := cf' }
      refine ⟨inv.uniq_submit, inv.cmd_valid, fun c hc hk => (hruns_iff _).mpr (inv.submit_task c hc hk),
        ⟨pl.trans inv.log_eq.1, inv.log_eq.2⟩, inv.dom_calls, by simpa [prec] using inv.dom_receipts,
        fun r => (inv.dom_starts r).trans (hruns_iff r).symm,
        fun r => (hcf_dom r).trans (hruns_iff r).symm,
        inv.late_dom, inv.mailbox_dom,
        fun r hr => (pruns r).mpr (hmid_ro_dom r (by rw [pro] at hr; exact hr)),
        by simpa [receiptOf, prec] using inv.receipt_kind,
        by simpa [pl] using inv.dispatched_bounds, inv.unseen, inv.calling, inv.late_dispatched,
        by simpa [receiptOf, prec] using inv.late_none, inv.silent,
        by simpa [receiptOf, pl, prec] using inv.reply_sound, inv.settled_sound,
        by simpa [receiptOf, pl, prec] using inv.performed_hist,
        by simpa [receiptOf, prec] using inv.host_committed, ?_,
        fun r hr hpos => inv.starts_born r ((hruns_iff r).mp hr) hpos,
        ?_, ?_, ?_, ?_, ?_, phq, inv.no_defied⟩
      · intro r hr hne
        have hrm := (pruns r).mp hr
        have hr' := (hmid_dom r).mp hrm
        have hne_old : runOf s.s.host r ≠ "none" := by
          rcases pstep r hrm with heq | ⟨hq, _⟩
          · rw [heq, hmid_get r hr'] at hne; intro h0; rw [h0] at hne; simp at hne
          · rw [hmid_get r hr'] at hq; intro h0; rw [h0] at hq; simp at hq
        obtain ⟨ho, d, hd, hp⟩ := inv.host_born r hr' hne_old
        exact ⟨by rw [pro]; exact ho, d, hd, hp⟩
      · intro r hr
        have hr' := (hruns_iff r).mp hr
        have := inv.counts_nonneg r hr'
        rw [hcf_get r hr']; split <;> dsimp only <;> omega
      · intro r hr
        have hr' := (hruns_iff r).mp hr
        have := inv.starts_le r hr'
        rw [hcf_get r hr']; split <;> dsimp only <;> omega
      · intro r hr hst
        have hrm := (pruns r).mp hr
        have hr' := (hmid_dom r).mp hrm
        have hmid_qp : runOf mid r = "queued" ∨ runOf mid r = "pending" := by
          rcases pstep r hrm with heq | ⟨hq, _⟩
          · rw [heq] at hst; exact hst
          · exact Or.inl hq
        rw [hmid_get r hr'] at hmid_qp
        rw [hcf_get r hr']
        by_cases hhq' : runOf s.s.host r = "heldQueued"
        · simp only [hhq', ite_true]; have := inv.starts_le r hr'; omega
        · rw [ite_eq_right hhq'] at hmid_qp ⊢
          by_cases hha' : runOf s.s.host r = "heldAttempt"
          · simp [hha'] at hmid_qp
          · rw [ite_eq_right hha'] at hmid_qp
            have := inv.runnable_budget r hr' hmid_qp; dsimp only; omega
      · intro r hr hst hc0
        rw [pl]
        have hrm := (pruns r).mp hr
        have hr' := (hmid_dom r).mp hrm
        have hmid_qpr : runOf mid r = "queued" ∨ runOf mid r = "pending" ∨ runOf mid r = "running" := by
          rcases pstep r hrm with heq | ⟨hq, _⟩
          · rw [heq] at hst; exact hst
          · exact Or.inl hq
        rw [hmid_get r hr'] at hmid_qpr
        rw [hcf_get r hr'] at hc0
        have hnn := (inv.counts_nonneg r hr').2
        by_cases hhq' : runOf s.s.host r = "heldQueued"
        · simp only [hhq', ite_true] at hc0; omega
        · rw [ite_eq_right hhq'] at hmid_qpr hc0
          by_cases hha' : runOf s.s.host r = "heldAttempt"
          · simp [hha'] at hmid_qpr
          · rw [ite_eq_right hha'] at hmid_qpr
            exact inv.unconfirmed_current r hr' hmid_qpr (by omega)
      · intro b hb; exact (inv.backups_ok b hb).mono (fun _ => Iff.rfl) hruns_iff (fun _ h => h)

theorem rerunsOnlyWhenConfirmed_holds : holds% rerunsOnlyWhenConfirmed := by
  intro _ th s h
  have inv := reachable_inv th s h
  simp [rerunsOnlyWhenConfirmed]
  intro r hr
  exact inv.starts_le r ((inv.dom_starts r).mp hr)

theorem settledOutcomeIsTrue_holds : holds% settledOutcomeIsTrue := by
  intro _ th s h
  have inv := reachable_inv th s h
  simp [settledOutcomeIsTrue]
  intro c hc
  obtain ⟨h1, h2⟩ := inv.settled_sound c hc
  exact ⟨h1, fun hst => (h2 hst).1⟩

theorem stopIsNotDefied_holds : holds% stopIsNotDefied := by
  intro _ th s h
  have inv := reachable_inv th s h
  simp [stopIsNotDefied]
  exact inv.no_defied

theorem heldQueueWaits_holds : holds% heldQueueWaits := by
  intro _ th s h
  have inv := reachable_inv th s h
  have hh := inv.held_queue
  simp [HeldQueue, runOf] at hh
  simp [heldQueueWaits]
  exact hh
