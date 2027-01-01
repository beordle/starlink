import Quint

/-! `specs/launch.qnt` 的三条安全性质对任意多个实例、任意多次授权、任意多步都成立。

归纳不变量核心：
1. 全局时序不等式：对每个实例，`checked ≤ lease + PROPAGATION` 且在途探测满足 `checked ≤ ping + PROPAGATION`。
   因此只要仍可认领（`lease < LEASE`），必有 `checked < LEASE + PROPAGATION = OLD`。
2. 唯一性与退场不等式：不同 `active` 实例持有互不相同的 `grant`；任意两个 `active` 实例中，`grant` 较小的那一个
   必已满足 `checked ≥ OLD`（从而不再能认领）；且在当前启动未兑换时，所有已有的 `active` 实例满足
   `s.launch.wait + checked ≥ OLD`，一旦 `wait = 0` 兑换，旧实例立即全部过期。
3. 灾备标记：`volumeIsStale = true` 时，当前启动必然尚未兑换且 `needsRecovery = true`。 -/

quint_module "../launch.qnt" (main := launchProtocol)
  (invariants := [atMostOneInstanceClaims, staleVolumeIsRecovered, endedInstanceStopsInTime])

#gen_steps

open Quint

abbrev instOf (s : State_) (i : String) : Instance := Map.get s.instances i

structure Inv (s : State_) : Prop where
  grants_nonneg : 0 ≤ s.grants
  launch_bounds : 0 ≤ s.launch.id ∧ 0 ≤ s.launch.grant ∧ s.launch.grant ≤ s.grants ∧
    0 ≤ s.launch.wait ∧ s.launch.wait ≤ OLD
  launch_zero : s.launch.id = 0 → s.launch.grant = 0 ∧ s.launch.redeemedBy = "" ∧ s.grants = 0
  launch_pos : 0 < s.launch.id → s.launch.grant = s.grants ∧ 1 ≤ s.grants
  cred_bounds : 0 ≤ s.credential ∧ s.credential ≤ s.grants
  cred_zero_unredeemed : s.launch.redeemedBy = "" → s.credential = 0
  cred_is_latest : 0 < s.credential → s.credential = s.launch.grant ∧ s.launch.redeemedBy ≠ ""
  stale : s.volumeIsStale = true → 0 < s.launch.id ∧ s.launch.redeemedBy = "" ∧ s.launch.needsRecovery = true
  honest_stale : s.startedOnStaleVolume = false
  status_kind : ∀ i ∈ s.instances,
    (instOf s i).status = "none" ∨ (instOf s i).status = "booted" ∨ (instOf s i).status = "active" ∨
    (instOf s i).status = "ended" ∨ (instOf s i).status = "dead"
  grant_bounds : ∀ i ∈ s.instances, 0 ≤ (instOf s i).grant ∧ (instOf s i).grant ≤ s.grants
  active_grant_pos : ∀ i ∈ s.instances,
    ((instOf s i).status = "active" ∨ (instOf s i).status = "booted") → 1 ≤ (instOf s i).grant ∧ 0 < s.launch.id
  active_not_unredeemed : ∀ i ∈ s.instances, (instOf s i).status = "active" → s.launch.redeemedBy = "" →
    (instOf s i).grant < s.launch.grant ∧ OLD ≤ s.launch.wait + (instOf s i).checked
  ages : ∀ i ∈ s.instances,
    0 ≤ (instOf s i).checked ∧ (instOf s i).checked ≤ OLD ∧
    0 ≤ (instOf s i).pong ∧ (instOf s i).pong ≤ OLD ∧
    0 ≤ (instOf s i).lease ∧ (instOf s i).lease ≤ OLD ∧
    ((instOf s i).ping = NO_PING ∨ (0 ≤ (instOf s i).ping ∧ (instOf s i).ping ≤ OLD))
  ping_bound : ∀ i ∈ s.instances, (instOf s i).ping ≠ NO_PING → (instOf s i).checked ≤ (instOf s i).ping + PROPAGATION
  lease_bound : ∀ i ∈ s.instances, (instOf s i).checked ≤ (instOf s i).lease + PROPAGATION
  distinct_active_grants : ∀ i ∈ s.instances, ∀ j ∈ s.instances,
    (instOf s i).status = "active" → (instOf s j).status = "active" →
    (instOf s i).grant = (instOf s j).grant → i = j
  older_active_expired : ∀ i ∈ s.instances, ∀ j ∈ s.instances,
    (instOf s i).status = "active" → (instOf s j).status = "active" →
    (instOf s i).grant < (instOf s j).grant → OLD ≤ (instOf s i).checked
  nonempty_ids : ∀ i ∈ s.instances, i ≠ ""

theorem Inv.initial {INSTANCES MAX_GRANTS} :
    Inv (initialState INSTANCES MAX_GRANTS) := by
  constructor <;> grind [initialState, NO_INSTANCE, OLD, PROPAGATION, LEASE, NO_PING]

/-- 只替换 `s.instances` 中单个键 `i` 对应的实例记录时保持 `Inv`。 -/
theorem Inv.update_inst {s : State_} (inv : Inv s) {i : String} {v : Instance}
    (hi : i ∈ s.instances)
    (hstatus : v.status = "none" ∨ v.status = "booted" ∨ v.status = "active" ∨ v.status = "ended" ∨ v.status = "dead")
    (hgrant : 0 ≤ v.grant ∧ v.grant ≤ s.grants)
    (hact_pos : (v.status = "active" ∨ v.status = "booted") → 1 ≤ v.grant ∧ 0 < s.launch.id)
    (hact_unr : v.status = "active" → s.launch.redeemedBy = "" → v.grant < s.launch.grant ∧ OLD ≤ s.launch.wait + v.checked)
    (hages : 0 ≤ v.checked ∧ v.checked ≤ OLD ∧ 0 ≤ v.pong ∧ v.pong ≤ OLD ∧ 0 ≤ v.lease ∧ v.lease ≤ OLD ∧
      (v.ping = NO_PING ∨ (0 ≤ v.ping ∧ v.ping ≤ OLD)))
    (hping : v.ping ≠ NO_PING → v.checked ≤ v.ping + PROPAGATION)
    (hlease : v.checked ≤ v.lease + PROPAGATION)
    (hdist : v.status = "active" → ∀ j ∈ s.instances, j ≠ i → (instOf s j).status = "active" → v.grant ≠ (instOf s j).grant)
    (hold_i : v.status = "active" → ∀ j ∈ s.instances, j ≠ i → (instOf s j).status = "active" → v.grant < (instOf s j).grant → OLD ≤ v.checked)
    (hold_j : v.status = "active" → ∀ j ∈ s.instances, j ≠ i → (instOf s j).status = "active" → (instOf s j).grant < v.grant → OLD ≤ (instOf s j).checked) :
    Inv { s with instances := Map.put s.instances i v } := by
  set insts' := Map.put s.instances i v
  have hmem : ∀ k, k ∈ insts' ↔ k ∈ s.instances := fun k => by
    simp only [insts', Map.mem_put]
    exact ⟨fun h => h.elim (fun heq => heq ▸ hi) id, Or.inr⟩
  have hget_eq : Map.get insts' i = v := by simp [insts', Map.get_put]
  have hget_ne : ∀ k, k ≠ i → Map.get insts' k = instOf s k := fun k hne' => by
    simp [insts', instOf, Map.get_put, hne'.symm]
  refine {
    grants_nonneg := inv.grants_nonneg
    launch_bounds := inv.launch_bounds
    launch_zero := inv.launch_zero
    launch_pos := inv.launch_pos
    cred_bounds := inv.cred_bounds
    cred_zero_unredeemed := inv.cred_zero_unredeemed
    cred_is_latest := inv.cred_is_latest
    stale := inv.stale
    honest_stale := inv.honest_stale
    status_kind := fun k hk => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using hstatus
      · simpa [instOf, hget_ne k heq] using inv.status_kind k hk'
    grant_bounds := fun k hk => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using hgrant
      · simpa [instOf, hget_ne k heq] using inv.grant_bounds k hk'
    active_grant_pos := fun k hk hact => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using hact_pos (by simpa [instOf, hget_eq] using hact)
      · simpa [instOf, hget_ne k heq] using inv.active_grant_pos k hk' (by simpa [instOf, hget_ne k heq] using hact)
    active_not_unredeemed := fun k hk hact hunr => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using hact_unr (by simpa [instOf, hget_eq] using hact) hunr
      · simpa [instOf, hget_ne k heq] using inv.active_not_unredeemed k hk' (by simpa [instOf, hget_ne k heq] using hact) hunr
    ages := fun k hk => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using hages
      · simpa [instOf, hget_ne k heq] using inv.ages k hk'
    ping_bound := fun k hk hnp => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using hping (by simpa [instOf, hget_eq] using hnp)
      · simpa [instOf, hget_ne k heq] using inv.ping_bound k hk' (by simpa [instOf, hget_ne k heq] using hnp)
    lease_bound := fun k hk => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using hlease
      · simpa [instOf, hget_ne k heq] using inv.lease_bound k hk'
    distinct_active_grants := fun a ha b hb ha_act hb_act hgeq => by
      have ha' := (hmem a).mp ha
      have hb' := (hmem b).mp hb
      by_cases hai : a = i <;> by_cases hbi : b = i
      · rw [hai, hbi]
      · subst hai
        exact absurd (by simpa [instOf, hget_eq, hget_ne b hbi] using hgeq)
          (hdist (by simpa [instOf, hget_eq] using ha_act) b hb' hbi (by simpa [instOf, hget_ne b hbi] using hb_act))
      · subst hbi
        exact absurd (by simpa [instOf, hget_eq, hget_ne a hai] using hgeq.symm)
          (hdist (by simpa [instOf, hget_eq] using hb_act) a ha' hai (by simpa [instOf, hget_ne a hai] using ha_act))
      · exact inv.distinct_active_grants a ha' b hb' (by simpa [instOf, hget_ne a hai] using ha_act)
          (by simpa [instOf, hget_ne b hbi] using hb_act) (by simpa [instOf, hget_ne a hai, hget_ne b hbi] using hgeq)
    older_active_expired := fun a ha b hb ha_act hb_act hlt => by
      have ha' := (hmem a).mp ha
      have hb' := (hmem b).mp hb
      by_cases hai : a = i <;> by_cases hbi : b = i
      · subst hai; subst hbi; simp [instOf, hget_eq] at hlt
      · subst hai
        simpa [instOf, hget_eq] using hold_i (by simpa [instOf, hget_eq] using ha_act) b hb' hbi
          (by simpa [instOf, hget_ne b hbi] using hb_act) (by simpa [instOf, hget_eq, hget_ne b hbi] using hlt)
      · subst hbi
        simpa [instOf, hget_ne a hai] using hold_j (by simpa [instOf, hget_eq] using hb_act) a ha' hai
          (by simpa [instOf, hget_ne a hai] using ha_act) (by simpa [instOf, hget_eq, hget_ne a hai] using hlt)
      · simpa [instOf, hget_ne a hai] using inv.older_active_expired a ha' b hb' (by simpa [instOf, hget_ne a hai] using ha_act)
          (by simpa [instOf, hget_ne b hbi] using hb_act) (by simpa [instOf, hget_ne a hai, hget_ne b hbi] using hlt)
    nonempty_ids := fun k hk => inv.nonempty_ids k ((hmem k).mp hk)
  }

/-- `endCredential` 只会把若干在线实例 `reject` 成 `"ended"`，其余字段全不变，因此必然保持 `Inv`。 -/
theorem Inv.endCredential_preserves {before after : State_} {noticed : Bool} (inv : Inv after) :
    Inv (endCredential before after noticed) := by
  cases noticed
  · simpa [endCredential] using inv
  · obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
    constructor <;> grind [endCredential, reject, NO_PING]

theorem Inv.createLaunch_new {s : State_} (inv : Inv s) {previousMayRun restored : Bool}
    (hprev : previousMayRun = true ∨ ∀ i ∈ s.instances, isAlive (instOf s i) = false) :
    Inv (createLaunch s false previousMayRun restored) := by
  obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
  cases previousMayRun <;> cases restored <;>
    constructor <;> grind [createLaunch, isAlive, OLD, PROPAGATION, LEASE, NO_PING]

theorem older_bounds {a : Int} (h0 : 0 ≤ a) (h1 : a ≤ OLD) : 0 ≤ older a ∧ older a ≤ OLD := by
  grind [older, OLD, PROPAGATION, LEASE]

theorem older_no_ping : older NO_PING = NO_PING := by
  simp [older, NO_PING]

theorem older_diff {a b : Int} (h0 : 0 ≤ a) (h1 : a ≤ OLD) (hb : 0 ≤ b) (hb1 : b ≤ OLD)
    (hd : a ≤ b + PROPAGATION) : older a ≤ older b + PROPAGATION := by
  grind [older, OLD, PROPAGATION, LEASE]

theorem older_wait {w c : Int} (hw : 0 ≤ w) (hc : 0 ≤ c) (hc1 : c ≤ OLD) (hsum : OLD ≤ w + c) :
    OLD ≤ (if 0 < w then w - 1 else 0) + older c := by
  grind [older, OLD, PROPAGATION, LEASE]

theorem older_ge {a : Int} (h0 : 0 ≤ a) (h1 : a ≤ OLD) : a ≤ older a := by
  grind [older, OLD, PROPAGATION, LEASE]

theorem Inv.tick_step {s : State_} (inv : Inv s) :
    Inv { s with
      launch := { s.launch with wait := if 0 < s.launch.wait then s.launch.wait - 1 else 0 }
      instances := Map.mapBy (Map.keys s.instances) fun i =>
        let inst := instOf s i
        { inst with
          checked := older inst.checked
          pong := older inst.pong
          ping := older inst.ping
          lease := older inst.lease } } := by
  refine {
    grants_nonneg := inv.grants_nonneg
    launch_bounds := by dsimp only; have := inv.launch_bounds; split <;> omega
    launch_zero := inv.launch_zero
    launch_pos := inv.launch_pos
    cred_bounds := inv.cred_bounds
    cred_zero_unredeemed := inv.cred_zero_unredeemed
    cred_is_latest := inv.cred_is_latest
    stale := inv.stale
    honest_stale := inv.honest_stale
    status_kind := fun i hi => by
      have hi' : i ∈ s.instances := by simpa using hi
      simpa [instOf, hi'] using inv.status_kind i hi'
    grant_bounds := fun i hi => by
      have hi' : i ∈ s.instances := by simpa using hi
      simpa [instOf, hi'] using inv.grant_bounds i hi'
    active_grant_pos := fun i hi hact => by
      have hi' : i ∈ s.instances := by simpa using hi
      simpa [instOf, hi'] using inv.active_grant_pos i hi' (by simpa [instOf, hi'] using hact)
    active_not_unredeemed := fun i hi hact hunr => by
      have hi' : i ∈ s.instances := by simpa using hi
      have h1 := inv.active_not_unredeemed i hi' (by simpa [instOf, hi'] using hact) hunr
      have hag := inv.ages i hi'
      have hlb := inv.launch_bounds
      simpa [instOf, hi'] using ⟨h1.1, older_wait hlb.2.2.2.1 hag.1 hag.2.1 h1.2⟩
    ages := fun i hi => by
      have hi' : i ∈ s.instances := by simpa using hi
      have hag := inv.ages i hi'
      have hc := older_bounds hag.1 hag.2.1
      have hp := older_bounds hag.2.2.1 hag.2.2.2.1
      have hl := older_bounds hag.2.2.2.2.1 hag.2.2.2.2.2.1
      have hpg : older (instOf s i).ping = NO_PING ∨ (0 ≤ older (instOf s i).ping ∧ older (instOf s i).ping ≤ OLD) := by
        rcases hag.2.2.2.2.2.2 with hnp | hpr
        · left; rw [hnp, older_no_ping]
        · right; exact older_bounds hpr.1 hpr.2
      simpa [instOf, hi'] using ⟨hc.1, hc.2, hp.1, hp.2, hl.1, hl.2, hpg⟩
    ping_bound := fun i hi hnp => by
      have hi' : i ∈ s.instances := by simpa using hi
      have hag := inv.ages i hi'
      have hnp' : (instOf s i).ping ≠ NO_PING := by
        intro heq; apply hnp; simpa [instOf, hi', heq] using older_no_ping
      have hpb := inv.ping_bound i hi' hnp'
      have hpr : 0 ≤ (instOf s i).ping ∧ (instOf s i).ping ≤ OLD := by
        rcases hag.2.2.2.2.2.2 with h1 | h2
        · exact absurd h1 hnp'
        · exact h2
      simpa [instOf, hi'] using older_diff hag.1 hag.2.1 hpr.1 hpr.2 hpb
    lease_bound := fun i hi => by
      have hi' : i ∈ s.instances := by simpa using hi
      have hag := inv.ages i hi'
      have hlb := inv.lease_bound i hi'
      simpa [instOf, hi'] using older_diff hag.1 hag.2.1 hag.2.2.2.2.1 hag.2.2.2.2.2.1 hlb
    distinct_active_grants := fun i hi j hj hia hja hgeq => by
      have hi' : i ∈ s.instances := by simpa using hi
      have hj' : j ∈ s.instances := by simpa using hj
      exact inv.distinct_active_grants i hi' j hj' (by simpa [instOf, hi'] using hia)
        (by simpa [instOf, hj'] using hja) (by simpa [instOf, hi', hj'] using hgeq)
    older_active_expired := fun i hi j hj hia hja hlt => by
      have hi' : i ∈ s.instances := by simpa using hi
      have hj' : j ∈ s.instances := by simpa using hj
      have hag := inv.ages i hi'
      have hge := older_ge hag.1 hag.2.1
      have hold := inv.older_active_expired i hi' j hj' (by simpa [instOf, hi'] using hia)
        (by simpa [instOf, hj'] using hja) (by simpa [instOf, hi', hj'] using hlt)
      simpa [instOf, hi'] using Int.le_trans hold hge
    nonempty_ids := fun i hi => inv.nonempty_ids i (by simpa using hi)
  }

theorem Inv.redeem_step {s : State_} (inv : Inv s) {i : String}
    (hi : i ∈ s.instances) (hboot : (instOf s i).status = "booted") (hcan : canRedeem s i = true) :
    Inv { s with
      credential := s.launch.grant
      launch := { s.launch with redeemedBy := i }
      instances := Map.setBy s.instances i fun inst => { inst with status := "active" }
      volumeIsStale := s.volumeIsStale && !s.launch.needsRecovery
      startedOnStaleVolume := s.startedOnStaleVolume || (s.volumeIsStale && !s.launch.needsRecovery) } := by
  have hcan' : s.revoked = false ∧ (instOf s i).grant = s.launch.grant ∧ s.launch.redeemedBy = "" ∧ s.launch.wait = 0 := by
    grind [canRedeem]
  have hne : i ≠ "" := inv.nonempty_ids i hi
  have hst_clean : (s.volumeIsStale && !s.launch.needsRecovery) = false := by
    cases hv : s.volumeIsStale
    · rfl
    · have := (inv.stale hv).2.2; simp [this]
  have hboot_pos := inv.active_grant_pos i hi (Or.inr hboot)
  set insts' := Map.setBy s.instances i fun inst => { inst with status := "active" }
  have hmem : ∀ k, k ∈ insts' ↔ k ∈ s.instances := fun k => by
    simp only [insts', Map.mem_setBy]
    exact ⟨fun h => h.elim (fun heq => heq ▸ hi) id, Or.inr⟩
  have hget_eq : Map.get insts' i = { instOf s i with status := "active" } := by
    simp [insts', instOf, Map.get_setBy]
  have hget_ne : ∀ k, k ≠ i → Map.get insts' k = instOf s k := fun k hne' => by
    simp [insts', instOf, Map.get_setBy, hne'.symm]
  refine {
    grants_nonneg := inv.grants_nonneg
    launch_bounds := inv.launch_bounds
    launch_zero := fun hz => by dsimp only at hz; omega
    launch_pos := inv.launch_pos
    cred_bounds := ⟨inv.launch_bounds.2.1, inv.launch_bounds.2.2.1⟩
    cred_zero_unredeemed := fun hu => absurd hu hne
    cred_is_latest := fun _ => ⟨rfl, hne⟩
    stale := fun hv => by rw [hst_clean] at hv; cases hv
    honest_stale := by simp [inv.honest_stale, hst_clean]
    status_kind := fun k hk => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simp [instOf, hget_eq]
      · simpa [instOf, hget_ne k heq] using inv.status_kind k hk'
    grant_bounds := fun k hk => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using inv.grant_bounds k hk'
      · simpa [instOf, hget_ne k heq] using inv.grant_bounds k hk'
    active_grant_pos := fun k hk hact => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using hboot_pos
      · simpa [instOf, hget_ne k heq] using inv.active_grant_pos k hk' (by simpa [instOf, hget_ne k heq] using hact)
    active_not_unredeemed := fun _ _ _ hu => absurd hu hne
    ages := fun k hk => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using inv.ages k hk'
      · simpa [instOf, hget_ne k heq] using inv.ages k hk'
    ping_bound := fun k hk hnp => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using inv.ping_bound k hk' (by simpa [instOf, hget_eq] using hnp)
      · simpa [instOf, hget_ne k heq] using inv.ping_bound k hk' (by simpa [instOf, hget_ne k heq] using hnp)
    lease_bound := fun k hk => by
      have hk' := (hmem k).mp hk
      by_cases heq : k = i
      · subst heq; simpa [instOf, hget_eq] using inv.lease_bound k hk'
      · simpa [instOf, hget_ne k heq] using inv.lease_bound k hk'
    distinct_active_grants := fun a ha b hb ha_act hb_act hgeq => by
      have ha' := (hmem a).mp ha
      have hb' := (hmem b).mp hb
      by_cases hai : a = i <;> by_cases hbi : b = i
      · rw [hai, hbi]
      · subst hai
        have hba : (instOf s b).status = "active" := by simpa [instOf, hget_ne b hbi] using hb_act
        have hlt := (inv.active_not_unredeemed b hb' hba hcan'.2.2.1).1
        have hgeq' : (instOf s a).grant = (instOf s b).grant := by simpa [instOf, hget_eq, hget_ne b hbi] using hgeq
        dsimp [instOf] at *; omega
      · subst hbi
        have haa : (instOf s a).status = "active" := by simpa [instOf, hget_ne a hai] using ha_act
        have hlt := (inv.active_not_unredeemed a ha' haa hcan'.2.2.1).1
        have hgeq' : (instOf s a).grant = (instOf s b).grant := by simpa [instOf, hget_eq, hget_ne a hai] using hgeq
        dsimp [instOf] at *; omega
      · exact inv.distinct_active_grants a ha' b hb' (by simpa [instOf, hget_ne a hai] using ha_act)
          (by simpa [instOf, hget_ne b hbi] using hb_act) (by simpa [instOf, hget_ne a hai, hget_ne b hbi] using hgeq)
    older_active_expired := fun a ha b hb ha_act hb_act hlt => by
      have ha' := (hmem a).mp ha
      have hb' := (hmem b).mp hb
      by_cases hai : a = i <;> by_cases hbi : b = i
      · subst hai; subst hbi; simp [instOf, hget_eq] at hlt
      · subst hai
        have hba : (instOf s b).status = "active" := by simpa [instOf, hget_ne b hbi] using hb_act
        have hlt_b := (inv.active_not_unredeemed b hb' hba hcan'.2.2.1).1
        have hlt' : (instOf s a).grant < (instOf s b).grant := by simpa [instOf, hget_eq, hget_ne b hbi] using hlt
        dsimp [instOf] at *; omega
      · subst hbi
        have haa : (instOf s a).status = "active" := by simpa [instOf, hget_ne a hai] using ha_act
        have h2 := (inv.active_not_unredeemed a ha' haa hcan'.2.2.1).2
        have : OLD ≤ (instOf s a).checked := by omega
        simpa [instOf, hget_ne a hai] using this
      · simpa [instOf, hget_ne a hai] using inv.older_active_expired a ha' b hb' (by simpa [instOf, hget_ne a hai] using ha_act)
          (by simpa [instOf, hget_ne b hbi] using hb_act) (by simpa [instOf, hget_ne a hai, hget_ne b hbi] using hlt)
    nonempty_ids := fun k hk => inv.nonempty_ids k ((hmem k).mp hk)
  }

theorem reachable_inv : ∀ {INSTANCES MAX_GRANTS} (th : Theory INSTANCES MAX_GRANTS) s,
    (relationalTransitionSystem INSTANCES MAX_GRANTS).reachable th s → Inv s.s := by
  refine reachable_induction (fun _ s => Inv s.s) (fun _ _ _ h => ?_) (fun _ s _ _ inv h => ?_)
  · cases h; exact Inv.initial
  · cases h
    case CreateLaunch prev rest noticed _ _ _ _ _ hprev =>
      apply Inv.endCredential_preserves
      exact inv.createLaunch_new (by simpa [isAlive] using hprev)
    case Revoke noticed _ _ =>
      apply Inv.endCredential_preserves
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind [OLD, PROPAGATION, LEASE, NO_PING]
    case RetryLaunch =>
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind [createLaunch, OLD, PROPAGATION, LEASE, NO_PING]
    case Redeem i hi hboot =>
      by_cases hcan : canRedeem s.s i = true
      · simp only [if_pos hcan]
        exact inv.redeem_step (by simpa using hi) hboot hcan
      · simp only [if_neg hcan]
        exact inv
    case Tick => exact inv.tick_step
    case Boot i hi hnone hid =>
      have hi' : i ∈ s.s.instances := by simpa using hi
      have hlb := inv.launch_bounds
      have hlp := inv.launch_pos hid
      exact inv.update_inst hi' (by simp [NO_INSTANCE]) (by simp [NO_INSTANCE]; omega)
        (fun _ => by simp [NO_INSTANCE]; omega) (by simp [NO_INSTANCE])
        (by simp [NO_INSTANCE, OLD, PROPAGATION, LEASE, NO_PING])
        (by simp [NO_INSTANCE, NO_PING]) (by simp [NO_INSTANCE, OLD, PROPAGATION, LEASE])
        (by simp [NO_INSTANCE]) (by simp [NO_INSTANCE]) (by simp [NO_INSTANCE])
    case Terminate i hi halive =>
      have hi' : i ∈ s.s.instances := by simpa using hi
      have hgn := inv.grants_nonneg
      exact inv.update_inst hi' (by simp [NO_INSTANCE]) (by simp [NO_INSTANCE]; omega)
        (by simp [NO_INSTANCE]) (by simp [NO_INSTANCE])
        (by simp [NO_INSTANCE, OLD, PROPAGATION, LEASE, NO_PING])
        (by simp [NO_INSTANCE, NO_PING]) (by simp [NO_INSTANCE, OLD, PROPAGATION, LEASE])
        (by simp [NO_INSTANCE]) (by simp [NO_INSTANCE]) (by simp [NO_INSTANCE])
    case LoseConnection i hi hon =>
      have hi' : i ∈ s.s.instances := by simpa using hi
      have hst := inv.status_kind i hi'
      have hgr := inv.grant_bounds i hi'
      have hap := inv.active_grant_pos i hi'
      have hau := inv.active_not_unredeemed i hi'
      have hag := inv.ages i hi'
      have hlb := inv.lease_bound i hi'
      exact inv.update_inst hi' (by simpa using hst) (by simpa using hgr)
        (fun h => hap (by simpa using h)) (fun h hu => hau (by simpa using h) hu)
        (by grind [OLD, PROPAGATION, LEASE, NO_PING]) (by simp [NO_PING]) (by simpa using hlb)
        (fun h j hj hne hja hgeq => hne (inv.distinct_active_grants i hi' j hj (by simpa using h) hja (by simpa using hgeq)).symm)
        (fun h j hj _ hja hlt => inv.older_active_expired i hi' j hj (by simpa using h) hja (by simpa using hlt))
        (fun h j hj _ hja hlt => inv.older_active_expired j hj i hi' hja (by simpa using h) (by simpa using hlt))
    case Connect i hi hact hnoff =>
      have hi' : i ∈ s.s.instances := by simpa using hi
      have hgr := inv.grant_bounds i hi'
      have hap := inv.active_grant_pos i hi' (Or.inl hact)
      have hag := inv.ages i hi'
      by_cases hcred : s.s.credential = (Map.get s.s.instances i).grant
      · simp only [if_pos hcred]
        have hcpos : 0 < s.s.credential := by dsimp [instOf] at hap; omega
        have hcl := inv.cred_is_latest hcpos
        have hlp := inv.launch_pos hap.2
        exact inv.update_inst hi' (by simp [hact]) (by simpa using hgr)
          (fun _ => hap) (fun _ hu => absurd hu hcl.2)
          (by grind [OLD, PROPAGATION, LEASE, NO_PING])
          (by simp [NO_PING]) (by grind [OLD, PROPAGATION, LEASE])
          (fun _ j hj hne hja hgeq => hne (inv.distinct_active_grants i hi' j hj hact hja (by simpa using hgeq)).symm)
          (fun _ j hj _ _ hlt => by have := (inv.grant_bounds j hj).2; dsimp [instOf] at *; omega)
          (fun _ j hj _ hja hlt => inv.older_active_expired j hj i hi' hja hact (by simpa using hlt))
      · simp only [if_neg hcred]
        exact inv.update_inst hi' (by simp [reject]) (by simpa [reject] using hgr)
          (by simp [reject]) (by simp [reject]) (by grind [reject, OLD, PROPAGATION, LEASE, NO_PING])
          (by simp [reject, NO_PING]) (by simpa [reject] using inv.lease_bound i hi')
          (by simp [reject]) (by simp [reject]) (by simp [reject])
    case Recheck i hi hon =>
      have hi' : i ∈ s.s.instances := by simpa using hi
      have hst := inv.status_kind i hi'
      have hgr := inv.grant_bounds i hi'
      have hap := inv.active_grant_pos i hi'
      have hag := inv.ages i hi'
      by_cases hcred : s.s.credential = (Map.get s.s.instances i).grant
      · simp only [if_pos hcred]
        exact inv.update_inst hi' (by simpa using hst) (by simpa using hgr)
          (fun h => hap (by simpa using h))
          (fun h hu => by
            have := (hap (Or.inl (by simpa using h))).1
            have := inv.cred_zero_unredeemed hu
            dsimp [instOf] at *; omega)
          (by grind [OLD, PROPAGATION, LEASE, NO_PING])
          (fun hnp => by grind [OLD, PROPAGATION, LEASE, NO_PING])
          (by grind [OLD, PROPAGATION, LEASE])
          (fun h j hj hne hja hgeq => hne (inv.distinct_active_grants i hi' j hj (by simpa using h) hja (by simpa using hgeq)).symm)
          (fun h j hj _ _ hlt => by
            have h1 := hap (Or.inl (by simpa using h))
            have hcpos : 0 < s.s.credential := by dsimp [instOf] at *; omega
            have hcl := inv.cred_is_latest hcpos
            have hlp := inv.launch_pos h1.2
            have := (inv.grant_bounds j hj).2
            dsimp [instOf] at *; omega)
          (fun h j hj _ hja hlt => inv.older_active_expired j hj i hi' hja (by simpa using h) (by simpa using hlt))
      · simp only [if_neg hcred]
        exact inv.update_inst hi' (by simp [reject]) (by simpa [reject] using hgr)
          (by simp [reject]) (by simp [reject]) (by grind [reject, OLD, PROPAGATION, LEASE, NO_PING])
          (by simp [reject, NO_PING]) (by simpa [reject] using inv.lease_bound i hi')
          (by simp [reject]) (by simp [reject]) (by simp [reject])
    case PodPings i hi hon hnp =>
      have hi' : i ∈ s.s.instances := by simpa using hi
      have hst := inv.status_kind i hi'
      have hgr := inv.grant_bounds i hi'
      have hap := inv.active_grant_pos i hi'
      have hau := inv.active_not_unredeemed i hi'
      have hag := inv.ages i hi'
      have hlb := inv.lease_bound i hi'
      by_cases hchk : (instOf s.s i).checked < PROPAGATION
      · simp only [hchk, ↓reduceIte]
        exact inv.update_inst hi' (by simpa using hst) (by simpa using hgr)
          (fun h => hap (by simpa using h)) (fun h hu => hau (by simpa using h) hu)
          (by grind [OLD, PROPAGATION, LEASE, NO_PING])
          (fun _ => by grind [OLD, PROPAGATION, LEASE, NO_PING])
          (by simpa using hlb)
          (fun h j hj hne hja hgeq => hne (inv.distinct_active_grants i hi' j hj (by simpa using h) hja (by simpa using hgeq)).symm)
          (fun h j hj _ hja hlt => inv.older_active_expired i hi' j hj (by simpa using h) hja (by simpa using hlt))
          (fun h j hj _ hja hlt => inv.older_active_expired j hj i hi' hja (by simpa using h) (by simpa using hlt))
      · simp only [hchk, ↓reduceIte]
        exact inv.update_inst hi' (by simpa using hst) (by simpa using hgr)
          (fun h => hap (by simpa using h)) (fun h hu => hau (by simpa using h) hu)
          (by grind [OLD, PROPAGATION, LEASE, NO_PING])
          (fun _ => by grind [OLD, PROPAGATION, LEASE, NO_PING])
          (by simpa using hlb)
          (fun h j hj hne hja hgeq => hne (inv.distinct_active_grants i hi' j hj (by simpa using h) hja (by simpa using hgeq)).symm)
          (fun h j hj _ hja hlt => inv.older_active_expired i hi' j hj (by simpa using h) hja (by simpa using hlt))
          (fun h j hj _ hja hlt => inv.older_active_expired j hj i hi' hja (by simpa using h) (by simpa using hlt))
    case HostPongs i hi hon hnp =>
      have hi' : i ∈ s.s.instances := by simpa using hi
      have hst := inv.status_kind i hi'
      have hgr := inv.grant_bounds i hi'
      have hap := inv.active_grant_pos i hi'
      have hau := inv.active_not_unredeemed i hi'
      have hag := inv.ages i hi'
      have hpb := inv.ping_bound i hi' hnp
      have hlb := inv.lease_bound i hi'
      have hping_range : 0 ≤ (instOf s.s i).ping ∧ (instOf s.s i).ping ≤ OLD := by
        rcases hag.2.2.2.2.2.2 with h1 | h2
        · exact absurd h1 hnp
        · exact h2
      by_cases hlt : (instOf s.s i).ping < (instOf s.s i).lease
      · simp only [hlt, ↓reduceIte]
        exact inv.update_inst hi' (by simpa using hst) (by simpa using hgr)
          (fun h => hap (by simpa using h)) (fun h hu => hau (by simpa using h) hu)
          (by grind [OLD, PROPAGATION, LEASE, NO_PING])
          (by simp [NO_PING])
          (by simpa using hpb)
          (fun h j hj hne hja hgeq => hne (inv.distinct_active_grants i hi' j hj (by simpa using h) hja (by simpa using hgeq)).symm)
          (fun h j hj _ hja hlt2 => inv.older_active_expired i hi' j hj (by simpa using h) hja (by simpa using hlt2))
          (fun h j hj _ hja hlt2 => inv.older_active_expired j hj i hi' hja (by simpa using h) (by simpa using hlt2))
      · simp only [hlt, ↓reduceIte]
        exact inv.update_inst hi' (by simpa using hst) (by simpa using hgr)
          (fun h => hap (by simpa using h)) (fun h hu => hau (by simpa using h) hu)
          (by grind [OLD, PROPAGATION, LEASE, NO_PING])
          (by simp [NO_PING])
          (by simpa using hlb)
          (fun h j hj hne hja hgeq => hne (inv.distinct_active_grants i hi' j hj (by simpa using h) hja (by simpa using hgeq)).symm)
          (fun h j hj _ hja hlt2 => inv.older_active_expired i hi' j hj (by simpa using h) hja (by simpa using hlt2))
          (fun h j hj _ hja hlt2 => inv.older_active_expired j hj i hi' hja (by simpa using h) (by simpa using hlt2))

theorem staleVolumeIsRecovered_holds : holds% staleVolumeIsRecovered := by
  intro _ _ th s h
  have inv := (reachable_inv th s h).honest_stale
  simp [staleVolumeIsRecovered]
  exact inv

theorem endedInstanceStopsInTime_holds : holds% endedInstanceStopsInTime := by
  intro _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : ∀ i ∈ s.s.instances, mayClaim s.s i = true → (Map.get s.s.instances i).checked < OLD := by
    intro i hi hclaim
    have hlb := inv.lease_bound i hi
    dsimp [instOf] at hlb
    simp [mayClaim] at hclaim
    have : OLD = PROPAGATION + LEASE := rfl
    omega
  simp [endedInstanceStopsInTime]
  exact hgoal

theorem atMostOneInstanceClaims_holds : holds% atMostOneInstanceClaims := by
  intro _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : Set.size (Set.filter (Map.keys s.s.instances) (fun i => mayClaim s.s i)) ≤ 1 := by
    set claimers := Set.filter (Map.keys s.s.instances) (fun i => mayClaim s.s i)
    by_cases hne : ∃ w, w ∈ claimers
    · obtain ⟨w, hw⟩ := hne
      have hsz : Set.size claimers ≤ Set.size (Set.ofList [w]) :=
        Set.size_le_of_subseteq fun i hi => by
          have hi' : i ∈ s.s.instances ∧ mayClaim s.s i = true := by simpa [claimers] using hi
          have hw' : w ∈ s.s.instances ∧ mayClaim s.s w = true := by simpa [claimers] using hw
          have hlbi := inv.lease_bound i hi'.1
          have hlbw := inv.lease_bound w hw'.1
          dsimp [instOf] at hlbi hlbw
          have hci : (Map.get s.s.instances i).checked < OLD := by
            simp [mayClaim] at hi'; have : OLD = PROPAGATION + LEASE := rfl; omega
          have hcw : (Map.get s.s.instances w).checked < OLD := by
            simp [mayClaim] at hw'; have : OLD = PROPAGATION + LEASE := rfl; omega
          have hsi : (Map.get s.s.instances i).status = "active" := by simp [mayClaim] at hi'; exact hi'.2.1
          have hsw : (Map.get s.s.instances w).status = "active" := by simp [mayClaim] at hw'; exact hw'.2.1
          have heq : i = w := by
            by_cases hlt : (Map.get s.s.instances i).grant < (Map.get s.s.instances w).grant
            · have := inv.older_active_expired i hi'.1 w hw'.1 hsi hsw hlt; dsimp [instOf] at this; omega
            · by_cases hgt : (Map.get s.s.instances w).grant < (Map.get s.s.instances i).grant
              · have := inv.older_active_expired w hw'.1 i hi'.1 hsw hsi hgt; dsimp [instOf] at this; omega
              · exact inv.distinct_active_grants i hi'.1 w hw'.1 hsi hsw (by dsimp [instOf]; omega)
          simp [heq]
      rw [Set.size_ofList (by simp)] at hsz
      exact hsz
    · have hsz : Set.size claimers ≤ Set.size (Set.ofList ([] : List String)) :=
        Set.size_le_of_subseteq fun i hi => absurd ⟨i, hi⟩ hne
      rw [Set.size_ofList (by simp)] at hsz
      simp at hsz
      omega
  simp [atMostOneInstanceClaims]
  exact hgoal
