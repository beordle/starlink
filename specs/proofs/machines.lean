import Quint

/-! `specs/machines.qnt` 的四条安全性质对任意 `MAX_BINDINGS`、任意 `MAX_EPOCHS`、任意多步都成立。

归纳不变量核心：只要机器已知当前绑定（`allowed > 0`），它的最低代次 `floor` 一定不低于历史放行过的最大代次
`newestAdmitted`（重启清零后，下次收到网关全量状态时 `floor` 会提升到网关当前 `epoch ≥ newestAdmitted`）；
且任何运行中的执行进程其代次恰好等于 `floor`、绑定恰好等于 `allowed`。 -/

quint_module "../machines.qnt" (main := machinesProtocol)
  (invariants := [olderBrainNeverReturns, processMatchesKnownBinding, connectionsNeedProcess, floorCoversProcess])

#gen_steps

open Quint

structure Inv (s : State_) : Prop where
  binding_bounds : 0 ≤ s.binding ∧ s.binding ≤ s.bindings
  epoch_pos : 1 ≤ s.epoch
  tickets_valid : ∀ t ∈ s.tickets, 1 ≤ t.binding ∧ t.binding ≤ s.bindings ∧ 1 ≤ t.epoch ∧ t.epoch ≤ s.epoch
  newest_bounds : 0 ≤ s.newestAdmitted ∧ s.newestAdmitted ≤ s.epoch
  allowed_nonneg : 0 ≤ s.machine.allowed
  floor_bounds : 0 ≤ s.machine.floor ∧ s.machine.floor ≤ s.epoch
  floor_covers_newest : 0 < s.machine.allowed → s.newestAdmitted ≤ s.machine.floor
  proc_binding_nonneg : 0 ≤ s.machine.process.binding
  proc_conn_nonneg : 0 ≤ s.machine.process.connections
  proc_alive : 0 < s.machine.process.binding →
    s.machine.process.binding = s.machine.allowed ∧
    0 < s.machine.allowed ∧
    s.machine.process.epoch = s.machine.floor
  proc_empty : s.machine.process.binding = 0 →
    s.machine.process.epoch = 0 ∧ s.machine.process.connections = 0

theorem Inv.initial {MAX_BINDINGS MAX_EPOCHS} :
    Inv (initialState MAX_BINDINGS MAX_EPOCHS) := by
  constructor <;> grind [initialState, FRESH_MACHINE, NO_PROCESS]

theorem reachable_inv : ∀ {MAX_BINDINGS MAX_EPOCHS} (th : Theory MAX_BINDINGS MAX_EPOCHS) s,
    (relationalTransitionSystem MAX_BINDINGS MAX_EPOCHS).reachable th s → Inv s.s := by
  refine reachable_induction (fun _ s => Inv s.s) (fun _ _ _ h => ?_) (fun _ s _ _ inv h => ?_)
  · cases h; exact Inv.initial
  · obtain ⟨_, _, _, _, _, _, _, _, _, _, _⟩ := inv
    cases h <;> constructor <;>
      grind [applyState, endStale, admits, admit, max, FRESH_MACHINE, NO_PROCESS, MAX_CONNECTIONS]

theorem olderBrainNeverReturns_holds : holds% olderBrainNeverReturns := by
  intro _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : 0 < s.s.machine.process.binding → s.s.newestAdmitted ≤ s.s.machine.process.epoch := by
    intro hb
    have h1 := inv.proc_alive hb
    have h2 := inv.floor_covers_newest h1.2.1
    omega
  simp [olderBrainNeverReturns]
  exact hgoal

theorem processMatchesKnownBinding_holds : holds% processMatchesKnownBinding := by
  intro _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : 0 < s.s.machine.process.binding → s.s.machine.process.binding = s.s.machine.allowed :=
    fun hb => (inv.proc_alive hb).1
  simp [processMatchesKnownBinding]
  exact hgoal

theorem connectionsNeedProcess_holds : holds% connectionsNeedProcess := by
  intro _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : 0 < s.s.machine.process.connections → 0 < s.s.machine.process.binding := by
    intro hc
    have h0 := inv.proc_binding_nonneg
    have he := inv.proc_empty
    omega
  simp [connectionsNeedProcess]
  exact hgoal

theorem floorCoversProcess_holds : holds% floorCoversProcess := by
  intro _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : s.s.machine.process.epoch ≤ s.s.machine.floor := by
    by_cases hb : 0 < s.s.machine.process.binding
    · have h1 := inv.proc_alive hb
      omega
    · have h0 : s.s.machine.process.binding = 0 := by have := inv.proc_binding_nonneg; omega
      have h1 := inv.proc_empty h0
      have h2 := inv.floor_bounds
      omega
  simp [floorCoversProcess]
  exact hgoal
