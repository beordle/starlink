import Quint

/-! `specs/e2e_composition.qnt` 的五条跨层端到端安全性质对任意 `COMMANDS` 集合、
任意灾备次数 `MAX_DR`、任意大脑代次 `MAX_EPOCHS`、任意网关重启次数 `MAX_RESTARTS` 与任意多步都成立。 -/

quint_module "../e2e_composition.qnt" (main := e2eCompositionProtocol)
  (invariants := [
    e2eRunsAtMostOnce,
    e2eWithdrawnNeverRuns,
    e2eNoExecutionWhenUnbound,
    e2eCommittedMatchesReceipt,
    e2eDrStaleNeverExecutes
  ])

#gen_steps

open Quint

structure Inv (COMMANDS : Set String) (s : State_) : Prop where
  outbox_dom : ∀ c, c ∈ s.outbox ↔ c ∈ COMMANDS
  mailbox_dom : ∀ c, c ∈ s.mailbox ↔ c ∈ COMMANDS
  receipts_dom : ∀ c, c ∈ s.receipts ↔ c ∈ COMMANDS
  runs_dom : ∀ c, c ∈ s.runs ↔ c ∈ COMMANDS
  runs_bound : ∀ c ∈ COMMANDS, 0 ≤ Map.get s.runs c ∧ Map.get s.runs c ≤ 1
  runs_iff_committed : ∀ c ∈ COMMANDS,
    (Map.get s.runs c = 1 ↔ Map.get s.receipts c = "committed") ∧
    (Map.get s.runs c = 0 ↔ Map.get s.receipts c ≠ "committed")
  runs_exec_bound : ∀ c ∈ COMMANDS, Map.get s.runs c > 0 → c ∈ s.execBoundOk
  none_not_attempted : ∀ c ∈ COMMANDS,
    (Map.get s.outbox c).status = "none" → (Map.get s.outbox c).attempted = false
  not_attempted_absent : ∀ c ∈ COMMANDS,
    (Map.get s.outbox c).attempted = false → (Map.get s.mailbox c).status = "absent"
  withdrawn_not_attempted : ∀ c ∈ COMMANDS,
    (Map.get s.outbox c).status = "withdrawn" → (Map.get s.outbox c).attempted = false
  absent_no_receipt : ∀ c ∈ COMMANDS,
    (Map.get s.mailbox c).status = "absent" →
      Map.get s.receipts c = "none" ∧ Map.get s.runs c = 0
  pending_no_receipt : ∀ c ∈ COMMANDS,
    (Map.get s.mailbox c).status = "pending" →
      Map.get s.receipts c = "none" ∧ Map.get s.runs c = 0
  cancelled_no_receipt : ∀ c ∈ COMMANDS,
    (Map.get s.mailbox c).status = "cancelled" →
      Map.get s.receipts c = "none" ∧ Map.get s.runs c = 0
  committed_has_receipt : ∀ c ∈ COMMANDS,
    (Map.get s.mailbox c).status = "committed" →
      Map.get s.receipts c = "committed" ∧ Map.get s.runs c = 1
  inflight_dispatched : ∀ m ∈ s.inFlight,
    m.cmd ∈ COMMANDS ∧
    (Map.get s.mailbox m.cmd).status ≠ "absent" ∧
    (Map.get s.mailbox m.cmd).status ≠ "pending" ∧
    (Map.get s.mailbox m.cmd).status ≠ "cancelled"

/-- 通用引理：把一条非 `absent`/`pending`/`cancelled` 的指令对应的 `mailbox` 改为 `"committed"` 或 `"closed"`，
同时把 `inFlight` 缩小，并保持其余字段不变。 -/
private theorem inv_settle_mailbox {COMMANDS : Set String} {s : State_}
    (inv : Inv COMMANDS s)
    {x : String} {newStatus : String} {nextInFlight : Set InFlightReq}
    (hx : x ∈ COMMANDS)
    (hcur : (Map.get s.mailbox x).status ≠ "absent" ∧
            (Map.get s.mailbox x).status ≠ "pending" ∧
            (Map.get s.mailbox x).status ≠ "cancelled")
    (hnew : newStatus = "committed" ∨ newStatus = "closed")
    (hcom : newStatus = "committed" → Map.get s.receipts x = "committed")
    (hsub : ∀ m, m ∈ nextInFlight → m ∈ s.inFlight) :
    Inv COMMANDS {
      s with
      inFlight := nextInFlight,
      mailbox := Map.put s.mailbox x { (Map.get s.mailbox x) with status := newStatus }
    } := by
  refine {
    outbox_dom := inv.outbox_dom
    mailbox_dom := fun c => by have := inv.mailbox_dom c; grind
    receipts_dom := inv.receipts_dom
    runs_dom := inv.runs_dom
    runs_bound := inv.runs_bound
    runs_iff_committed := inv.runs_iff_committed
    runs_exec_bound := inv.runs_exec_bound
    none_not_attempted := inv.none_not_attempted
    not_attempted_absent := fun c hcm hna => by
      have hab := inv.not_attempted_absent c hcm hna
      by_cases hcx : c = x
      · subst hcx; grind
      · grind
    withdrawn_not_attempted := inv.withdrawn_not_attempted
    absent_no_receipt := fun c hcm hst => by
      by_cases hcx : c = x
      · subst hcx; grind
      · have := inv.absent_no_receipt c hcm; grind
    pending_no_receipt := fun c hcm hst => by
      by_cases hcx : c = x
      · subst hcx; grind
      · have := inv.pending_no_receipt c hcm; grind
    cancelled_no_receipt := fun c hcm hst => by
      by_cases hcx : c = x
      · subst hcx; grind
      · have := inv.cancelled_no_receipt c hcm; grind
    committed_has_receipt := fun c hcm hst => by
      by_cases hcx : c = x
      · subst hcx
        have hns : newStatus = "committed" := by grind
        have hrc := hcom hns
        exact ⟨hrc, (inv.runs_iff_committed c hcm).1.mpr hrc⟩
      · have := inv.committed_has_receipt c hcm; grind
    inflight_dispatched := fun m hm => by
      have hinf := inv.inflight_dispatched m (hsub m hm)
      by_cases hmx : m.cmd = x
      · rw [hmx]; grind
      · grind
  }

/-- 通用引理：给一条尚未有回执（`receipts[x] = "none"`）的指令写入非 `"committed"` 回执，
并可选地把活跃 `mailbox[x]` 封口为 `"closed"`。 -/
private theorem inv_close_non_committed {COMMANDS : Set String} {s : State_}
    (inv : Inv COMMANDS s)
    {x : String} {newReceipt : String} {nextInFlight : Set InFlightReq} {closeMb : Bool}
    (hx : x ∈ COMMANDS)
    (hnone : Map.get s.receipts x = "none")
    (hcur : (Map.get s.mailbox x).status ≠ "absent" ∧
            (Map.get s.mailbox x).status ≠ "pending" ∧
            (Map.get s.mailbox x).status ≠ "cancelled")
    (hrec : newReceipt ≠ "committed")
    (hsub : ∀ m, m ∈ nextInFlight → m ∈ s.inFlight) :
    Inv COMMANDS {
      s with
      inFlight := nextInFlight,
      receipts := Map.put s.receipts x newReceipt,
      mailbox := if closeMb then Map.put s.mailbox x { (Map.get s.mailbox x) with status := "closed" } else s.mailbox
    } := by
  refine {
    outbox_dom := inv.outbox_dom
    mailbox_dom := fun c => by have := inv.mailbox_dom c; cases closeMb <;> grind
    receipts_dom := fun c => by have := inv.receipts_dom c; grind
    runs_dom := inv.runs_dom
    runs_bound := inv.runs_bound
    runs_iff_committed := fun c hcm => by
      have hrc := inv.runs_iff_committed c hcm
      by_cases hcx : c = x
      · subst hcx; grind
      · grind
    runs_exec_bound := inv.runs_exec_bound
    none_not_attempted := inv.none_not_attempted
    not_attempted_absent := fun c hcm hna => by
      have hab := inv.not_attempted_absent c hcm hna
      by_cases hcx : c = x
      · subst hcx; cases closeMb <;> grind
      · cases closeMb <;> grind
    withdrawn_not_attempted := inv.withdrawn_not_attempted
    absent_no_receipt := fun c hcm hst => by
      by_cases hcx : c = x
      · subst hcx; cases closeMb <;> grind
      · have := inv.absent_no_receipt c hcm; cases closeMb <;> grind
    pending_no_receipt := fun c hcm hst => by
      by_cases hcx : c = x
      · subst hcx; cases closeMb <;> grind
      · have := inv.pending_no_receipt c hcm; cases closeMb <;> grind
    cancelled_no_receipt := fun c hcm hst => by
      by_cases hcx : c = x
      · subst hcx; cases closeMb <;> grind
      · have := inv.cancelled_no_receipt c hcm; cases closeMb <;> grind
    committed_has_receipt := fun c hcm hst => by
      by_cases hcx : c = x
      · subst hcx
        have hcom := inv.committed_has_receipt c hcm
        cases closeMb <;> grind
      · have := inv.committed_has_receipt c hcm; cases closeMb <;> grind
    inflight_dispatched := fun m hm => by
      have hinf := inv.inflight_dispatched m (hsub m hm)
      by_cases hmx : m.cmd = x
      · rw [hmx]; cases closeMb <;> grind
      · cases closeMb <;> grind
  }

/-- 通用引理：`HostConsume` 正常执行分支（写入 `"committed"` 回执、`runs += 1`、加入 `execBoundOk`）。 -/
private theorem inv_commit_exec {COMMANDS : Set String} {s : State_}
    (inv : Inv COMMANDS s)
    {m : InFlightReq} {nextInFlight : Set InFlightReq} {nextExec : Set String}
    (hm : m ∈ s.inFlight)
    (hnone : Map.get s.receipts m.cmd = "none")
    (hsub : ∀ m', m' ∈ nextInFlight → m' ∈ s.inFlight)
    (hexec_self : m.cmd ∈ nextExec)
    (hexec_mono : ∀ c, c ∈ s.execBoundOk → c ∈ nextExec) :
    Inv COMMANDS {
      s with
      inFlight := nextInFlight,
      receipts := Map.put s.receipts m.cmd "committed",
      runs := Map.setBy s.runs m.cmd (fun n => n + 1),
      execBoundOk := nextExec,
      mailbox := if isActiveRow (Map.get s.mailbox m.cmd).status
                 then Map.put s.mailbox m.cmd { (Map.get s.mailbox m.cmd) with status := "committed" }
                 else s.mailbox
    } := by
  have hinf := inv.inflight_dispatched m hm
  have hmc : m.cmd ∈ COMMANDS := hinf.1
  have hrun0 : Map.get s.runs m.cmd = 0 :=
    (inv.runs_iff_committed m.cmd hmc).2.mpr (by rw [hnone]; decide)
  refine {
    outbox_dom := inv.outbox_dom
    mailbox_dom := fun c => by have := inv.mailbox_dom c; grind [isActiveRow]
    receipts_dom := fun c => by have := inv.receipts_dom c; grind
    runs_dom := fun c => by have := inv.runs_dom c; grind [Map.setBy]
    runs_bound := fun c hcm => by
      by_cases hcx : c = m.cmd
      · subst hcx; grind [Map.setBy]
      · have := inv.runs_bound c hcm; grind [Map.setBy]
    runs_iff_committed := fun c hcm => by
      by_cases hcx : c = m.cmd
      · subst hcx; grind [Map.setBy]
      · have := inv.runs_iff_committed c hcm; grind [Map.setBy]
    runs_exec_bound := fun c hcm hgt => by
      by_cases hcx : c = m.cmd
      · subst hcx; exact hexec_self
      · exact hexec_mono c (inv.runs_exec_bound c hcm (by grind [Map.setBy]))
    none_not_attempted := inv.none_not_attempted
    not_attempted_absent := fun c hcm hna => by
      have hab := inv.not_attempted_absent c hcm hna
      by_cases hcx : c = m.cmd
      · subst hcx; grind [isActiveRow]
      · grind [isActiveRow]
    withdrawn_not_attempted := inv.withdrawn_not_attempted
    absent_no_receipt := fun c hcm hst => by
      by_cases hcx : c = m.cmd
      · subst hcx; grind [isActiveRow]
      · have := inv.absent_no_receipt c hcm; grind [isActiveRow, Map.setBy]
    pending_no_receipt := fun c hcm hst => by
      by_cases hcx : c = m.cmd
      · subst hcx; grind [isActiveRow]
      · have := inv.pending_no_receipt c hcm; grind [isActiveRow, Map.setBy]
    cancelled_no_receipt := fun c hcm hst => by
      by_cases hcx : c = m.cmd
      · subst hcx; grind [isActiveRow]
      · have := inv.cancelled_no_receipt c hcm; grind [isActiveRow, Map.setBy]
    committed_has_receipt := fun c hcm hst => by
      by_cases hcx : c = m.cmd
      · subst hcx; grind [isActiveRow, Map.setBy]
      · have := inv.committed_has_receipt c hcm; grind [isActiveRow, Map.setBy]
    inflight_dispatched := fun m' hm' => by
      have hinf' := inv.inflight_dispatched m' (hsub m' hm')
      by_cases hmx : m'.cmd = m.cmd
      · rw [hmx]; grind [isActiveRow]
      · grind [isActiveRow]
  }

private theorem inv_step {COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS}
    {th : Theory COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS}
    {st st' : State (FieldAbstractType COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS)}
    (inv : Inv COMMANDS st.s)
    (h : Step th st st') :
    Inv COMMANDS st'.s := by
  cases h with
  | ClientQueue =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | ClientWithdrawLocal =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | ClientSendSubmit =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | ClientSyncLog =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | ClientWithdrawGateway =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | ClientLearnDone =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | OrchestratorWake =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | OrchestratorSleep =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | GatewayRestart =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | HostDrRestore =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | MachineBind =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | MachineUnbind =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | GatewayDispatch =>
    obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12, h13, h14, h15⟩ := inv
    constructor <;> grind
  | HostReconcileStale_0 x hx _ hdisp _ hrec =>
    exact inv_settle_mailbox inv hx (by grind) (Or.inl rfl) (fun _ => hrec) (fun _ hm => hm)
  | HostReconcileStale_1 x hx _ hdisp _ _ _ =>
    exact inv_settle_mailbox inv hx (by grind) (Or.inr rfl) (fun h => absurd h (by decide)) (fun _ hm => hm)
  | HostReconcileStale_2 x hx _ hdisp _ _ hnone =>
    exact inv_close_non_committed (closeMb := true) inv hx hnone (by grind) (by decide) (fun _ hm => hm)
  | HostConsume_0 m hm _ _ =>
    exact {
      inv with
      inflight_dispatched := fun m' hm' => inv.inflight_dispatched m' (by grind)
    }
  | HostConsume_1 m hm _ _ _ =>
    have hinf := inv.inflight_dispatched m hm
    by_cases hact : isActiveRow (Map.get st.s.mailbox m.cmd).status = true
    · simp only [hact, ↓reduceIte]
      by_cases hcom : Map.get st.s.receipts m.cmd = "committed"
      · simp only [hcom, ↓reduceIte]
        exact inv_settle_mailbox inv hinf.1 hinf.2 (Or.inl rfl) (fun _ => hcom) (fun _ hm' => by grind)
      · simp only [hcom, ↓reduceIte]
        exact inv_settle_mailbox inv hinf.1 hinf.2 (Or.inr rfl) (fun h => absurd h (by decide)) (fun _ hm' => by grind)
    · simp only [hact, ↓reduceIte]
      exact { inv with inflight_dispatched := fun m' hm' => inv.inflight_dispatched m' (by grind) }
  | HostConsume_2 m hm _ _ hnone _ =>
    have hinf := inv.inflight_dispatched m hm
    exact inv_close_non_committed (closeMb := isActiveRow (Map.get st.s.mailbox m.cmd).status)
      inv hinf.1 hnone hinf.2 (by decide) (fun _ hm' => by grind)
  | HostConsume_3 m hm _ _ hnone _ _ =>
    have hinf := inv.inflight_dispatched m hm
    exact inv_close_non_committed (closeMb := isActiveRow (Map.get st.s.mailbox m.cmd).status)
      inv hinf.1 hnone hinf.2 (by decide) (fun _ hm' => by grind)
  | HostConsume_4 m hm _ _ hnone _ _ =>
    exact inv_commit_exec inv hm hnone (fun _ hm' => by grind) (by grind) (fun _ hc => by grind)

theorem reachable_inv : ∀ {COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS}
    (th : Theory COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS) s,
    (relationalTransitionSystem COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS).reachable th s →
    Inv COMMANDS s.s := by
  intro COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS
  refine reachable_induction
    (fun _ st => Inv COMMANDS st.s)
    (fun _ _ _ h => by cases h; constructor <;> grind [EMPTY_OUTBOX, ABSENT_ROW])
    (fun _ _ _ _ inv h => inv_step inv h)

theorem e2eRunsAtMostOnce_holds : holds% e2eRunsAtMostOnce := by
  intro COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS th s h
  have inv := reachable_inv th s h
  simp [e2eRunsAtMostOnce]
  intro c hc
  exact (inv.runs_bound c hc).2

theorem e2eWithdrawnNeverRuns_holds : holds% e2eWithdrawnNeverRuns := by
  intro COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS th s h
  have inv := reachable_inv th s h
  simp [e2eWithdrawnNeverRuns]
  intro c hc hw
  rcases hw with hw1 | hw2
  · exact (inv.absent_no_receipt c hc
      (inv.not_attempted_absent c hc (inv.withdrawn_not_attempted c hc hw1))).2
  · exact (inv.cancelled_no_receipt c hc hw2).2

theorem e2eNoExecutionWhenUnbound_holds : holds% e2eNoExecutionWhenUnbound := by
  intro COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS th s h
  have inv := reachable_inv th s h
  simp [e2eNoExecutionWhenUnbound]
  intro c hc hrun
  exact inv.runs_exec_bound c hc hrun

theorem e2eCommittedMatchesReceipt_holds : holds% e2eCommittedMatchesReceipt := by
  intro COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS th s h
  have inv := reachable_inv th s h
  simp [e2eCommittedMatchesReceipt]
  intro c hc hcom
  exact inv.committed_has_receipt c hc hcom

theorem e2eDrStaleNeverExecutes_holds : holds% e2eDrStaleNeverExecutes := by
  intro COMMANDS MAX_DR MAX_EPOCHS MAX_RESTARTS th s h
  have inv := reachable_inv th s h
  simp [e2eDrStaleNeverExecutes]
  intro c hc hind
  have hind' : Map.get s.s.receipts c = "indeterminate" := hind
  exact (inv.runs_iff_committed c hc).2.mpr (by rw [hind']; decide)
