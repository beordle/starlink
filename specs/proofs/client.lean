import Quint

/-! `specs/client.qnt` 的七条安全性质对任意次重启、任意次断线、任意次 TTL 推进、任意多步都成立。

归纳不变量分为三块：
1. 本地发件箱与在途/滞留集合的一致性：任何曾离开本机（进入 `inFlight`、`stragglers` 或 `gwLedger`）的条目
   必定 `attempted = true`，绝不会因重启遗忘；本地撤回的条目从未进入过这三者。
2. 顺序约束：`t1` 不会被本地停止 TTL 淘汰；当 `t1` 仍在排队且早于 `s1` 时，`pump` 绝不放行 `s1`，
   因此 `s1` 既不在途也不在滞留集合，更不会先于 `t1` 登记到 `gwOrder`。
3. 审批冻结：`approvalExecs` 与 `gwLedger["a1"]` 严格同步（0 ↔ absent，1 ↔ committed），
   且已提交时 `approval.status` 只可能是 `submitting` 或 `committed`，确保重试必走查询收口而非二次执行。 -/

quint_module "../client.qnt" (main := clientProtocol)
  (invariants := [withdrawnNeverReachesGateway, attemptedNeverForgotten, stopNeverOvertakesTarget,
    stopWaitsForQueuedTarget, approvalAtMostOnce, approvalNeverHitsWrongEpoch, approvalCommittedIsTrue])

#gen_steps

open Quint

abbrev outboxOf (s : State_) (c : String) : OutboxRow := Map.get s.outbox c
abbrev gwOf (s : State_) (c : String) : String := Map.get s.gwLedger c

/-- `gwOrder` 里的元素只来自 `{"t1", "s1", "a1"}` 且互不重复，因此长度至多为 3。 -/
abbrev ValidOrder (xs : List String) : Prop :=
  xs.Nodup ∧ ∀ x ∈ xs, x = "t1" ∨ x = "s1" ∨ x = "a1"

theorem validOrder_len_le_three {xs : List String} (hv : ValidOrder xs) : xs.length ≤ 3 := by
  obtain ⟨hnd, hmem⟩ := hv
  match xs with
  | [] => simp
  | [_] => simp
  | [_, _] => simp
  | [_, _, _] => simp
  | a :: b :: c :: d :: _ =>
    exfalso
    have ha := hmem a (by simp)
    have hb := hmem b (by simp)
    have hc := hmem c (by simp)
    have hd := hmem d (by simp)
    simp only [List.nodup_cons, List.mem_cons, not_or] at hnd
    rcases ha with rfl | rfl | rfl <;>
    rcases hb with rfl | rfl | rfl <;>
    rcases hc with rfl | rfl | rfl <;>
    rcases hd with rfl | rfl | rfl <;>
    simp_all

/-- 往合法的 `gwOrder` 末尾追加不在其中的 `"s1"` 时，若 `"t1"` 已在其中，则 `"t1"` 的位置严格早于 `"s1"`。 -/
theorem indexIn_append_s1 {xs : List String} (hv : ValidOrder xs)
    (ht1 : "t1" ∈ xs) (hs1 : "s1" ∉ xs) :
    indexIn (xs ++ ["s1"]) "t1" < indexIn (xs ++ ["s1"]) "s1" := by
  obtain ⟨hnd, hmem⟩ := hv
  have hlen := validOrder_len_le_three ⟨hnd, hmem⟩
  match xs with
  | [] => simp at ht1
  | [a] =>
    have : a = "t1" := (by simpa using ht1 : "t1" = a).symm
    subst this; decide
  | [a, b] =>
    have ha := hmem a (by simp)
    have hb := hmem b (by simp)
    simp only [List.nodup_cons, List.mem_cons, List.not_mem_nil, or_false, not_or] at hnd ht1 hs1
    rcases ha with rfl | rfl | rfl <;> rcases hb with rfl | rfl | rfl <;>
      first | decide | (exfalso; simp_all)
  | [a, b, c] =>
    exfalso
    have ha := hmem a (by simp)
    have hb := hmem b (by simp)
    have hc := hmem c (by simp)
    simp only [List.nodup_cons, List.mem_cons, List.not_mem_nil, or_false, not_or] at hnd hs1
    rcases ha with rfl | rfl | rfl <;> rcases hb with rfl | rfl | rfl <;>
    rcases hc with rfl | rfl | rfl <;> simp_all
  | _ :: _ :: _ :: _ :: _ => simp at hlen

/-- 若 `"t1"` 与 `"s1"` 均已在 `gwOrder` 中且前者位置靠前，则末尾再追加新元素 `"a1"` 不会改变二者先后顺序。 -/
theorem indexIn_append_other {xs : List String} {x : String} (hv : ValidOrder xs)
    (hx_dom : x = "t1" ∨ x = "s1" ∨ x = "a1") (hx_new : x ∉ xs)
    (ht1 : "t1" ∈ xs) (hs1 : "s1" ∈ xs) (hlt : indexIn xs "t1" < indexIn xs "s1") :
    indexIn (xs ++ [x]) "t1" < indexIn (xs ++ [x]) "s1" := by
  obtain ⟨hnd, hmem⟩ := hv
  have hlen := validOrder_len_le_three ⟨hnd, hmem⟩
  match xs with
  | [] => simp at ht1
  | [a] =>
    simp only [List.mem_cons, List.not_mem_nil, or_false] at ht1 hs1
    rw [← ht1] at hs1; exact absurd hs1 (by decide)
  | [a, b] =>
    have ha := hmem a (by simp)
    have hb := hmem b (by simp)
    simp only [List.nodup_cons, List.mem_cons, List.not_mem_nil, or_false, not_or] at hnd ht1 hs1 hx_new
    rcases ha with rfl | rfl | rfl <;> rcases hb with rfl | rfl | rfl <;>
    rcases hx_dom with rfl | rfl | rfl <;>
      solve | decide | (exfalso; simp_all) | (exfalso; revert hlt; decide)
  | [a, b, c] =>
    exfalso
    have ha := hmem a (by simp)
    have hb := hmem b (by simp)
    have hc := hmem c (by simp)
    simp only [List.nodup_cons, List.mem_cons, List.not_mem_nil, or_false, not_or] at hnd hx_new
    rcases ha with rfl | rfl | rfl <;> rcases hb with rfl | rfl | rfl <;>
    rcases hc with rfl | rfl | rfl <;> rcases hx_dom with rfl | rfl | rfl <;> simp_all
  | _ :: _ :: _ :: _ :: _ => simp at hlen

structure Inv (s : State_) : Prop where
  outbox_dom : ∀ c, c ∈ s.outbox ↔ c = "t1" ∨ c = "s1"
  gw_dom : ∀ c, c ∈ s.gwLedger ↔ c = "t1" ∨ c = "s1" ∨ c = "a1"
  nextSeq_pos : 1 ≤ s.nextSeq
  outbox_seq : ∀ c, (c = "t1" ∨ c = "s1") → (outboxOf s c).status = "queued" →
    1 ≤ (outboxOf s c).seq ∧ (outboxOf s c).seq < s.nextSeq
  t1_never_rejected : (outboxOf s "t1").status ≠ "rejected"
  inflight_valid : ∀ c ∈ s.inFlight, (c = "t1" ∨ c = "s1") ∧
    (outboxOf s c).status = "queued" ∧ (outboxOf s c).attempted = true
  straggler_valid : ∀ c ∈ s.stragglers, (c = "t1" ∨ c = "s1") ∧
    ((outboxOf s c).status = "absent" ∨ (outboxOf s c).attempted = true)
  gw_attempted : ∀ c, (c = "t1" ∨ c = "s1") → gwOf s c ≠ "absent" →
    ((outboxOf s c).status = "absent" ∨ (outboxOf s c).attempted = true)
  withdrawn_clean : ∀ c ∈ s.withdrawnLocally, (c = "t1" ∨ c = "s1") ∧
    (outboxOf s c).status = "absent" ∧ c ∉ s.inFlight ∧ c ∉ s.stragglers ∧ gwOf s c = "absent"
  gwOrder_valid : ValidOrder s.gwOrder
  gwOrder_mem : ∀ c, c ∈ s.gwOrder ↔ ((c = "t1" ∨ c = "s1" ∨ c = "a1") ∧ gwOf s c ≠ "absent")
  queued_order_blocks_s1 : (outboxOf s "t1").status = "queued" → (outboxOf s "s1").status = "queued" →
    (outboxOf s "t1").seq < (outboxOf s "s1").seq →
    "s1" ∉ s.inFlight ∧ "s1" ∉ s.stragglers ∧ gwOf s "s1" = "absent"
  t1_preceded_blocks_s1 : s.t1PrecededS1 = true → "t1" ∉ s.withdrawnLocally →
    ((outboxOf s "t1").status = "queued" ∧ "s1" ∉ s.inFlight ∧ "s1" ∉ s.stragglers ∧ gwOf s "s1" = "absent" ∧
      ((outboxOf s "s1").status = "queued" → (outboxOf s "t1").seq < (outboxOf s "s1").seq)) ∨
    (gwOf s "t1" ≠ "absent" ∧ (gwOf s "s1" = "absent" ∨ indexIn s.gwOrder "t1" < indexIn s.gwOrder "s1"))
  card_epoch_valid : s.cardEpoch = 1 ∨ s.cardEpoch = 2
  approval_sync :
    (s.approvalExecs = 0 ∧ gwOf s "a1" = "absent" ∧ s.appliedEpoch = 0 ∧ s.approval.status ≠ "committed") ∨
    (s.approvalExecs = 1 ∧ gwOf s "a1" = "committed" ∧ s.appliedEpoch = 1 ∧
      (s.approval.status = "submitting" ∨ s.approval.status = "committed"))

theorem Inv.initial {RESTARTS LOSSES TTL_ADVANCES} :
    Inv (initialState RESTARTS LOSSES TTL_ADVANCES) := by
  constructor <;> grind [initialState, OUTBOX_CMDS, ALL_CMDS]

/-- `expireLocal` 只可能把从未发出（`attempted = false`）的 `"s1"` 从 `"queued"` 标为 `"rejected"`，必然保持 `Inv`。 -/
theorem Inv.expireLocal_preserves {s : State_} (inv : Inv s) : Inv (expireLocal s) := by
  have ht1_not_exp : isLocallyExpiredStop s "t1" = false := by simp [isLocallyExpiredStop]
  set s' := expireLocal s
  have hdom : ∀ c, c ∈ s'.outbox ↔ c = "t1" ∨ c = "s1" := fun c => by
    simp [s', expireLocal, OUTBOX_CMDS]
  have ht1 : outboxOf s' "t1" = outboxOf s "t1" := by
    simp [s', expireLocal, outboxOf, OUTBOX_CMDS, ht1_not_exp]
  have hs1 : outboxOf s' "s1" =
      if isLocallyExpiredStop s "s1" = true then { outboxOf s "s1" with status := "rejected" }
      else outboxOf s "s1" := by
    simp [s', expireLocal, outboxOf, OUTBOX_CMDS]
  refine {
    outbox_dom := hdom
    gw_dom := inv.gw_dom
    nextSeq_pos := inv.nextSeq_pos
    outbox_seq := fun c hc hq => by
      rcases hc with rfl | rfl
      · rw [ht1] at hq ⊢; exact inv.outbox_seq "t1" (Or.inl rfl) hq
      · rw [hs1] at hq ⊢
        by_cases he : isLocallyExpiredStop s "s1" = true
        · simp [he] at hq
        · simp [he] at hq ⊢; exact inv.outbox_seq "s1" (Or.inr rfl) hq
    t1_never_rejected := by rw [ht1]; exact inv.t1_never_rejected
    inflight_valid := fun c hc => by
      have h1 := inv.inflight_valid c hc
      rcases h1.1 with rfl | rfl
      · rw [ht1]; exact h1
      · rw [hs1]
        have hnot : isLocallyExpiredStop s "s1" = false := by simp [isLocallyExpiredStop, outboxOf, h1.2.2]
        simpa [hnot] using h1
    straggler_valid := fun c hc => by
      have h1 := inv.straggler_valid c hc
      rcases h1.1 with rfl | rfl
      · rw [ht1]; exact h1
      · rw [hs1]
        by_cases he : isLocallyExpiredStop s "s1" = true
        · have hne : (outboxOf s "s1").status = "queued" ∧ (outboxOf s "s1").attempted = false := by
            grind [isLocallyExpiredStop]
          rcases h1.2 with ha | hat
          · exact absurd (ha.symm.trans hne.1) (by decide)
          · exact absurd (hat.symm.trans hne.2) (by decide)
        · simpa [he] using h1
    gw_attempted := fun c hc hgw => by
      have h1 := inv.gw_attempted c hc hgw
      rcases hc with rfl | rfl
      · rw [ht1]; exact h1
      · rw [hs1]
        by_cases he : isLocallyExpiredStop s "s1" = true
        · have hne : (outboxOf s "s1").status = "queued" ∧ (outboxOf s "s1").attempted = false := by
            grind [isLocallyExpiredStop]
          rcases h1 with ha | hat
          · exact absurd (ha.symm.trans hne.1) (by decide)
          · exact absurd (hat.symm.trans hne.2) (by decide)
        · simpa [he] using h1
    withdrawn_clean := fun c hc => by
      have h1 := inv.withdrawn_clean c hc
      rcases h1.1 with rfl | rfl
      · rw [ht1]; exact h1
      · rw [hs1]
        have hnot : isLocallyExpiredStop s "s1" = false := by simp [isLocallyExpiredStop, outboxOf, h1.2.1]
        simpa [s', expireLocal, hnot] using h1
    gwOrder_valid := inv.gwOrder_valid
    gwOrder_mem := inv.gwOrder_mem
    queued_order_blocks_s1 := fun h1 h2 h3 => by
      rw [ht1] at h1 h3; rw [hs1] at h2 h3
      by_cases he : isLocallyExpiredStop s "s1" = true
      · simp [he] at h2
      · simp [he] at h2 h3; exact inv.queued_order_blocks_s1 h1 h2 h3
    t1_preceded_blocks_s1 := fun hp hnw => by
      rcases inv.t1_preceded_blocks_s1 hp hnw with hq | hg
      · left
        refine ⟨by rw [ht1]; exact hq.1, hq.2.1, hq.2.2.1, hq.2.2.2.1, fun hs1q => ?_⟩
        rw [ht1]; rw [hs1] at hs1q ⊢
        by_cases he : isLocallyExpiredStop s "s1" = true
        · simp [he] at hs1q
        · simp [he] at hs1q ⊢; exact hq.2.2.2.2 hs1q
      · right; exact hg
    card_epoch_valid := inv.card_epoch_valid
    approval_sync := inv.approval_sync
  }

/-- `pump` 在 `expireLocal` 之后，仅当联网时把无前序阻塞的 `queued` 条目加入 `inFlight` 并设 `attempted = true`，保持 `Inv`。 -/
theorem Inv.pump_preserves {s : State_} (inv : Inv s) : Inv (pump s) := by
  unfold pump
  have inv1 : Inv (expireLocal s) := inv.expireLocal_preserves
  generalize expireLocal s = e at inv1 ⊢
  dsimp only
  split
  · exact inv1
  · next hconn =>
    set ready := Set.filter OUTBOX_CMDS fun c =>
      decide ((Map.get e.outbox c).status = "queued") && !Set.mem c e.inFlight && !hasOutboxPredecessor e c
    have hready_mem : ∀ c, c ∈ ready ↔ (c = "t1" ∨ c = "s1") ∧
        (outboxOf e c).status = "queued" ∧ c ∉ e.inFlight ∧ hasOutboxPredecessor e c = false := fun c => by
      simp [ready, OUTBOX_CMDS, outboxOf]
      grind
    set ob' := Map.mapBy OUTBOX_CMDS fun c =>
      if Set.mem c ready = true then
        { attempted := true, enqueuedTick := (Map.get e.outbox c).enqueuedTick, seq := (Map.get e.outbox c).seq,
          status := (Map.get e.outbox c).status }
      else Map.get e.outbox c
    have hob_dom : ∀ c, c ∈ ob' ↔ c = "t1" ∨ c = "s1" := fun c => by simp [ob', OUTBOX_CMDS]
    have hob_get : ∀ c, (c = "t1" ∨ c = "s1") →
        Map.get ob' c = if c ∈ ready then { outboxOf e c with attempted := true } else outboxOf e c := fun c hc => by
      have hcin : c ∈ OUTBOX_CMDS := by simpa [OUTBOX_CMDS] using hc
      simp [ob', outboxOf, hcin]
    have hob_status : ∀ c, (c = "t1" ∨ c = "s1") → (Map.get ob' c).status = (outboxOf e c).status := fun c hc => by
      rw [hob_get c hc]; split <;> rfl
    have hob_seq : ∀ c, (c = "t1" ∨ c = "s1") → (Map.get ob' c).seq = (outboxOf e c).seq := fun c hc => by
      rw [hob_get c hc]; split <;> rfl
    have hob_att : ∀ c, (c = "t1" ∨ c = "s1") → (outboxOf e c).attempted = true → (Map.get ob' c).attempted = true := fun c hc ha => by
      rw [hob_get c hc]; split <;> simp [ha]
    have hs1_blocked : (outboxOf e "t1").status = "queued" → (outboxOf e "s1").status = "queued" →
        (outboxOf e "t1").seq < (outboxOf e "s1").seq → "s1" ∉ ready := fun h1 h2 h3 hr => by
      have hp := ((hready_mem "s1").mp hr).2.2.2
      simp [hasOutboxPredecessor, outboxOf, h1, h3] at hp
    refine {
      outbox_dom := hob_dom
      gw_dom := inv1.gw_dom
      nextSeq_pos := inv1.nextSeq_pos
      outbox_seq := fun c hc hq => by
        dsimp [outboxOf] at hq ⊢
        rw [hob_status c hc] at hq; rw [hob_seq c hc]; exact inv1.outbox_seq c hc hq
      t1_never_rejected := by dsimp [outboxOf]; rw [hob_status "t1" (Or.inl rfl)]; exact inv1.t1_never_rejected
      inflight_valid := fun c hc => by
        rcases (by simpa using hc : c ∈ e.inFlight ∨ c ∈ ready) with hif | hr
        · have h1 := inv1.inflight_valid c hif
          exact ⟨h1.1, by dsimp [outboxOf]; rw [hob_status c h1.1]; exact h1.2.1,
            by dsimp [outboxOf]; exact hob_att c h1.1 h1.2.2⟩
        · have h1 := (hready_mem c).mp hr
          refine ⟨h1.1, by dsimp [outboxOf]; rw [hob_status c h1.1]; exact h1.2.1, ?_⟩
          dsimp [outboxOf]; rw [hob_get c h1.1, if_pos hr]
      straggler_valid := fun c hc => by
        have h1 := inv1.straggler_valid c hc
        refine ⟨h1.1, ?_⟩
        rcases h1.2 with ha | hat
        · left; dsimp [outboxOf]; rw [hob_status c h1.1]; exact ha
        · right; dsimp [outboxOf]; exact hob_att c h1.1 hat
      gw_attempted := fun c hc hgw => by
        rcases inv1.gw_attempted c hc hgw with ha | hat
        · left; dsimp [outboxOf]; rw [hob_status c hc]; exact ha
        · right; dsimp [outboxOf]; exact hob_att c hc hat
      withdrawn_clean := fun c hc => by
        have h1 := inv1.withdrawn_clean c hc
        have hnr : c ∉ ready := fun hr => by
          have := ((hready_mem c).mp hr).2.1
          exact absurd (h1.2.1.symm.trans this) (by decide)
        refine ⟨h1.1, by dsimp [outboxOf]; rw [hob_status c h1.1]; exact h1.2.1,
          by simp [h1.2.2.1, hnr], h1.2.2.2.1, h1.2.2.2.2⟩
      gwOrder_valid := inv1.gwOrder_valid
      gwOrder_mem := inv1.gwOrder_mem
      queued_order_blocks_s1 := fun h1 h2 h3 => by
        dsimp [outboxOf] at h1 h2 h3
        rw [hob_status "t1" (Or.inl rfl)] at h1
        rw [hob_status "s1" (Or.inr rfl)] at h2
        rw [hob_seq "t1" (Or.inl rfl), hob_seq "s1" (Or.inr rfl)] at h3
        have hprev := inv1.queued_order_blocks_s1 h1 h2 h3
        have hnr := hs1_blocked h1 h2 h3
        exact ⟨by simp [hprev.1, hnr], hprev.2.1, hprev.2.2⟩
      t1_preceded_blocks_s1 := fun hp hnw => by
        rcases inv1.t1_preceded_blocks_s1 hp hnw with hq | hg
        · left
          have hnr : "s1" ∉ ready := fun hr => by
            have h1 := (hready_mem "s1").mp hr
            have hlt := hq.2.2.2.2 h1.2.1
            exact hs1_blocked hq.1 h1.2.1 hlt hr
          refine ⟨by dsimp [outboxOf]; rw [hob_status "t1" (Or.inl rfl)]; exact hq.1,
            by simp [hq.2.1, hnr], hq.2.2.1, hq.2.2.2.1, fun hs1q => ?_⟩
          dsimp [outboxOf] at hs1q ⊢
          rw [hob_status "s1" (Or.inr rfl)] at hs1q
          rw [hob_seq "t1" (Or.inl rfl), hob_seq "s1" (Or.inr rfl)]
          exact hq.2.2.2.2 hs1q
        · right; exact hg
      card_epoch_valid := inv1.card_epoch_valid
      approval_sync := inv1.approval_sync
    }

/-- `gwRegister` 对 `t1` / `s1` 按幂等登记到 `gwLedger` 与 `gwOrder`（前提：若为 `s1` 则必不在被 `t1` 阻塞的状态）。 -/
theorem Inv.gwRegister_preserves {s : State_} (inv : Inv s) {c : String}
    (hc : c = "t1" ∨ c = "s1")
    (hatt : (outboxOf s c).status = "absent" ∨ (outboxOf s c).attempted = true)
    (hnw : c ∉ s.withdrawnLocally)
    (hs1_ok : c = "s1" →
      ((outboxOf s "t1").status = "queued" → (outboxOf s "s1").status = "queued" → ¬(outboxOf s "t1").seq < (outboxOf s "s1").seq) ∧
      (s.t1PrecededS1 = true → "t1" ∉ s.withdrawnLocally → gwOf s "t1" ≠ "absent")) :
    Inv (gwRegister s c) := by
  unfold gwRegister
  by_cases habs : Map.get s.gwLedger c = "absent"
  · simp only [habs, ne_eq, not_true_eq_false, decide_false, Bool.false_eq_true, ↓reduceIte]
    set nextStatus : String := if decide (c = "t1") = true then "pending" else "committed"
    have hns_ne : nextStatus ≠ "absent" := by
      dsimp [nextStatus]; split <;> decide
    have hc_not_in : c ∉ s.gwOrder := fun hin =>
      ((inv.gwOrder_mem c).mp hin).2 habs
    set gl' := Map.put s.gwLedger c nextStatus
    have hdom' : ∀ k, k ∈ gl' ↔ k = "t1" ∨ k = "s1" ∨ k = "a1" := fun k => by
      simp only [gl', Map.mem_put, inv.gw_dom]
      rcases hc with rfl | rfl <;> grind
    have hget_eq : Map.get gl' c = nextStatus := by simp [gl', Map.get_put]
    have hget_ne : ∀ k, k ≠ c → Map.get gl' k = gwOf s k := fun k hne => by
      simp [gl', Map.get_put, gwOf, hne.symm]
    have hc_ne_a1 : c ≠ "a1" := by rcases hc with rfl | rfl <;> decide
    refine {
      outbox_dom := inv.outbox_dom
      gw_dom := hdom'
      nextSeq_pos := inv.nextSeq_pos
      outbox_seq := inv.outbox_seq
      t1_never_rejected := inv.t1_never_rejected
      inflight_valid := inv.inflight_valid
      straggler_valid := inv.straggler_valid
      gw_attempted := fun k hk hgw => by
        by_cases heq : k = c
        · subst heq; exact hatt
        · dsimp [gwOf] at hgw; rw [hget_ne k heq] at hgw; exact inv.gw_attempted k hk hgw
      withdrawn_clean := fun k hk => by
        have hne : k ≠ c := fun heq => hnw (heq ▸ hk)
        have h1 := inv.withdrawn_clean k hk
        exact ⟨h1.1, h1.2.1, h1.2.2.1, h1.2.2.2.1, by dsimp [gwOf]; rw [hget_ne k hne]; exact h1.2.2.2.2⟩
      gwOrder_valid := by
        refine ⟨?_, fun x hx => ?_⟩
        · rw [List.nodup_append]
          refine ⟨inv.gwOrder_valid.1, by simp, fun x hx y hy => ?_⟩
          have : y = c := by simpa using hy
          subst this; intro heq; subst heq; exact hc_not_in hx
        · rcases List.mem_append.mp hx with h1 | h2
          · exact inv.gwOrder_valid.2 x h1
          · have : x = c := by simpa using h2
            subst this; rcases hc with rfl | rfl <;> simp
      gwOrder_mem := fun k => by
        rw [List.mem_append, inv.gwOrder_mem k]
        by_cases heq : k = c
        · subst heq; simp [gwOf, hget_eq, hns_ne]
          rcases hc with rfl | rfl <;> simp
        · simp [gwOf, hget_ne k heq, heq]
      queued_order_blocks_s1 := fun h1 h2 h3 => by
        have hprev := inv.queued_order_blocks_s1 h1 h2 h3
        have hne : "s1" ≠ c := fun heq => (hs1_ok heq.symm).1 h1 h2 h3
        exact ⟨hprev.1, hprev.2.1, by dsimp [gwOf]; rw [hget_ne "s1" hne]; exact hprev.2.2⟩
      t1_preceded_blocks_s1 := fun hp hnw1 => by
        rcases inv.t1_preceded_blocks_s1 hp hnw1 with hq | hg
        · by_cases heq : c = "s1"
          · subst heq
            have ht1_ne : gwOf s "t1" ≠ "absent" := (hs1_ok rfl).2 hp hnw1
            have ht1_in : "t1" ∈ s.gwOrder := (inv.gwOrder_mem "t1").mpr ⟨Or.inl rfl, ht1_ne⟩
            right
            refine ⟨by dsimp [gwOf]; rw [hget_ne "t1" (by decide)]; exact ht1_ne, Or.inr ?_⟩
            exact indexIn_append_s1 inv.gwOrder_valid ht1_in hc_not_in
          · have hct1 : c = "t1" := by
              rcases hc with rfl | rfl
              · rfl
              · exact absurd rfl heq
            subst hct1
            right
            refine ⟨by dsimp [gwOf]; rw [hget_eq]; exact hns_ne, Or.inl ?_⟩
            dsimp [gwOf]; rw [hget_ne "s1" (by decide)]; exact hq.2.2.2.1
        · right
          by_cases heq : c = "s1"
          · subst heq
            have ht1_in : "t1" ∈ s.gwOrder := (inv.gwOrder_mem "t1").mpr ⟨Or.inl rfl, hg.1⟩
            refine ⟨by dsimp [gwOf]; rw [hget_ne "t1" (by decide)]; exact hg.1, Or.inr ?_⟩
            exact indexIn_append_s1 inv.gwOrder_valid ht1_in hc_not_in
          · have hct1 : c = "t1" := by
              rcases hc with rfl | rfl
              · rfl
              · exact absurd rfl heq
            subst hct1
            exact absurd habs hg.1
      card_epoch_valid := inv.card_epoch_valid
      approval_sync := by
        dsimp [gwOf]; rw [hget_ne "a1" hc_ne_a1.symm]; exact inv.approval_sync
    }
  · simp only [habs, ne_eq, not_false_eq_true, decide_true, ↓reduceIte]
    exact inv

/-- 审批 `a1` 在 `gwLedger` 登记为 `"committed"` 并追加到 `gwOrder` 时保持 `Inv`（供 `ack_lost` 与 `commit` 复用）。 -/
theorem Inv.commit_approval {s : State_} (inv : Inv s)
    (habs : gwOf s "a1" = "absent") (hexec0 : s.approvalExecs = 0)
    (hepoch : s.cardEpoch = 1)
    {appStatus : String} (happ : appStatus = "submitting" ∨ appStatus = "committed")
    {conn' : Bool} {if' str' : Set String} {losses' : Int}
    (hif_sub : ∀ c ∈ if', c ∈ s.inFlight)
    (hstr_sub : ∀ c ∈ str', c ∈ s.stragglers ∨ c ∈ s.inFlight) :
    Inv { s with
      approval := { status := appStatus, originEpoch := 1 }
      gwLedger := Map.put s.gwLedger "a1" "committed"
      gwOrder := s.gwOrder ++ ["a1"]
      appliedEpoch := s.cardEpoch
      approvalExecs := s.approvalExecs + 1
      connected := conn'
      inFlight := if'
      stragglers := str'
      lossesLeft := losses' } := by
  have ha1_not_in : "a1" ∉ s.gwOrder := fun hin => ((inv.gwOrder_mem "a1").mp hin).2 habs
  set gl' := Map.put s.gwLedger "a1" "committed"
  have hdom' : ∀ k, k ∈ gl' ↔ k = "t1" ∨ k = "s1" ∨ k = "a1" := fun k => by
    simp only [gl', Map.mem_put, inv.gw_dom]; grind
  have hget_eq : Map.get gl' "a1" = "committed" := by simp [gl', Map.get_put]
  have hget_ne : ∀ k, k ≠ "a1" → Map.get gl' k = gwOf s k := fun k hne => by
    simp [gl', Map.get_put, gwOf, hne.symm]
  refine {
    outbox_dom := inv.outbox_dom
    gw_dom := hdom'
    nextSeq_pos := inv.nextSeq_pos
    outbox_seq := inv.outbox_seq
    t1_never_rejected := inv.t1_never_rejected
    inflight_valid := fun c hc => inv.inflight_valid c (hif_sub c hc)
    straggler_valid := fun c hc => by
      rcases hstr_sub c hc with hs | hi
      · exact inv.straggler_valid c hs
      · have h1 := inv.inflight_valid c hi; exact ⟨h1.1, Or.inr h1.2.2⟩
    gw_attempted := fun c hc hgw => by
      have hne : c ≠ "a1" := by rcases hc with rfl | rfl <;> decide
      dsimp [gwOf] at hgw; rw [hget_ne c hne] at hgw
      exact inv.gw_attempted c hc hgw
    withdrawn_clean := fun c hc => by
      have h1 := inv.withdrawn_clean c hc
      have hne : c ≠ "a1" := by rcases h1.1 with rfl | rfl <;> decide
      refine ⟨h1.1, h1.2.1, fun hif => h1.2.2.1 (hif_sub c hif), fun hstr => ?_, by dsimp [gwOf]; rw [hget_ne c hne]; exact h1.2.2.2.2⟩
      rcases hstr_sub c hstr with hs | hi
      · exact h1.2.2.2.1 hs
      · exact h1.2.2.1 hi
    gwOrder_valid := by
      refine ⟨?_, fun x hx => ?_⟩
      · rw [List.nodup_append]
        refine ⟨inv.gwOrder_valid.1, by simp, fun x hx y hy => ?_⟩
        have : y = "a1" := by simpa using hy
        subst this; intro heq; subst heq; exact ha1_not_in hx
      · rcases List.mem_append.mp hx with h1 | h2
        · exact inv.gwOrder_valid.2 x h1
        · have : x = "a1" := by simpa using h2
          subst this; simp
    gwOrder_mem := fun k => by
      rw [List.mem_append, inv.gwOrder_mem k]
      by_cases heq : k = "a1"
      · subst heq; simp [gwOf, hget_eq]
      · simp [gwOf, hget_ne k heq, heq]
    queued_order_blocks_s1 := fun h1 h2 h3 => by
      have hprev := inv.queued_order_blocks_s1 h1 h2 h3
      refine ⟨fun hif => hprev.1 (hif_sub "s1" hif), fun hstr => ?_, by dsimp [gwOf]; rw [hget_ne "s1" (by decide)]; exact hprev.2.2⟩
      rcases hstr_sub "s1" hstr with hs | hi
      · exact hprev.2.1 hs
      · exact hprev.1 hi
    t1_preceded_blocks_s1 := fun hp hnw1 => by
      rcases inv.t1_preceded_blocks_s1 hp hnw1 with hq | hg
      · left
        refine ⟨hq.1, fun hif => hq.2.1 (hif_sub "s1" hif), fun hstr => ?_,
          by dsimp [gwOf]; rw [hget_ne "s1" (by decide)]; exact hq.2.2.2.1, hq.2.2.2.2⟩
        rcases hstr_sub "s1" hstr with hs | hi
        · exact hq.2.2.1 hs
        · exact hq.2.1 hi
      · right
        refine ⟨by dsimp [gwOf]; rw [hget_ne "t1" (by decide)]; exact hg.1, ?_⟩
        rcases hg.2 with hs1_abs | hlt
        · left; dsimp [gwOf]; rw [hget_ne "s1" (by decide)]; exact hs1_abs
        · by_cases hs1_abs : gwOf s "s1" = "absent"
          · left; dsimp [gwOf]; rw [hget_ne "s1" (by decide)]; exact hs1_abs
          · right
            have ht1_in : "t1" ∈ s.gwOrder := (inv.gwOrder_mem "t1").mpr ⟨Or.inl rfl, hg.1⟩
            have hs1_in : "s1" ∈ s.gwOrder := (inv.gwOrder_mem "s1").mpr ⟨Or.inr (Or.inl rfl), hs1_abs⟩
            exact indexIn_append_other inv.gwOrder_valid (Or.inr (Or.inr rfl)) ha1_not_in ht1_in hs1_in hlt
    card_epoch_valid := inv.card_epoch_valid
    approval_sync := by
      right
      refine ⟨by dsimp only; omega, by dsimp [gwOf]; exact hget_eq, by dsimp only; exact hepoch, by dsimp only; exact happ⟩
  }

/-- 从本地发件箱移除 `c`（可选同时记入 `withdrawnLocally`）时保持 `Inv`。 -/
theorem Inv.removeOutbox_preserves {s : State_} (inv : Inv s) {c : String}
    (hc : c = "t1" ∨ c = "s1")
    {addWithdrawn : Bool}
    (ht1_ok : c = "t1" → addWithdrawn = false → s.t1PrecededS1 = true → "t1" ∉ s.withdrawnLocally → gwOf s "t1" ≠ "absent")
    (hw_ok : addWithdrawn = true → c ∉ s.stragglers ∧ gwOf s c = "absent") :
    Inv (let r := removeOutbox s c
      if addWithdrawn then { r with withdrawnLocally := Set.union s.withdrawnLocally (Set.ofList [c]) } else r) := by
  set ob' := Map.put s.outbox c { status := "absent", attempted := false, enqueuedTick := 0, seq := 0 }
  set if' := Set.exclude s.inFlight (Set.ofList [c])
  have hob_dom : ∀ k, k ∈ ob' ↔ k = "t1" ∨ k = "s1" := fun k => by
    simp only [ob', Map.mem_put, inv.outbox_dom]; rcases hc with rfl | rfl <;> grind
  have hob_eq : Map.get ob' c = { status := "absent", attempted := false, enqueuedTick := 0, seq := 0 } := by
    simp [ob', Map.get_put]
  have hob_ne : ∀ k, k ≠ c → Map.get ob' k = outboxOf s k := fun k hne => by
    simp [ob', outboxOf, Map.get_put, hne.symm]
  have hif_mem : ∀ k, k ∈ if' ↔ k ∈ s.inFlight ∧ k ≠ c := fun k => by
    simp [if', Set.mem_exclude]
  cases addWithdrawn
  · dsimp only [removeOutbox]
    refine {
      outbox_dom := hob_dom
      gw_dom := inv.gw_dom
      nextSeq_pos := inv.nextSeq_pos
      outbox_seq := fun k hk hq => by
        by_cases heq : k = c
        · subst heq; dsimp [outboxOf] at hq; rw [hob_eq] at hq; simp at hq
        · dsimp [outboxOf] at hq ⊢; rw [hob_ne k heq] at hq ⊢; exact inv.outbox_seq k hk hq
      t1_never_rejected := by
        by_cases heq : "t1" = c
        · subst heq; dsimp [outboxOf]; rw [hob_eq]; decide
        · dsimp [outboxOf]; rw [hob_ne "t1" heq]; exact inv.t1_never_rejected
      inflight_valid := fun k hk => by
        obtain ⟨hki, hne⟩ := (hif_mem k).mp hk
        have h1 := inv.inflight_valid k hki
        dsimp [outboxOf]; rw [hob_ne k hne]; exact h1
      straggler_valid := fun k hk => by
        have h1 := inv.straggler_valid k hk
        by_cases heq : k = c
        · subst heq; refine ⟨h1.1, Or.inl ?_⟩; dsimp [outboxOf]; rw [hob_eq]
        · dsimp [outboxOf]; rw [hob_ne k heq]; exact h1
      gw_attempted := fun k hk hgw => by
        by_cases heq : k = c
        · subst heq; left; dsimp [outboxOf]; rw [hob_eq]
        · dsimp [outboxOf]; rw [hob_ne k heq]; exact inv.gw_attempted k hk hgw
      withdrawn_clean := fun k hk => by
        have h1 := inv.withdrawn_clean k hk
        refine ⟨h1.1, ?_, fun h => h1.2.2.1 ((hif_mem k).mp h).1, h1.2.2.2.1, h1.2.2.2.2⟩
        by_cases heq : k = c
        · subst heq; dsimp [outboxOf]; rw [hob_eq]
        · dsimp [outboxOf]; rw [hob_ne k heq]; exact h1.2.1
      gwOrder_valid := inv.gwOrder_valid
      gwOrder_mem := inv.gwOrder_mem
      queued_order_blocks_s1 := fun h1 h2 h3 => by
        by_cases ht : "t1" = c
        · subst ht; dsimp [outboxOf] at h1; rw [hob_eq] at h1; simp at h1
        · by_cases hs : "s1" = c
          · subst hs; dsimp [outboxOf] at h2; rw [hob_eq] at h2; simp at h2
          · dsimp [outboxOf] at h1 h2 h3; rw [hob_ne "t1" ht] at h1 h3; rw [hob_ne "s1" hs] at h2 h3
            have hprev := inv.queued_order_blocks_s1 h1 h2 h3
            exact ⟨fun h => hprev.1 ((hif_mem "s1").mp h).1, hprev.2.1, hprev.2.2⟩
      t1_preceded_blocks_s1 := fun hp hnw => by
        rcases inv.t1_preceded_blocks_s1 hp hnw with hq | hg
        · by_cases ht : "t1" = c
          · subst ht
            have ht1_gw := ht1_ok rfl rfl hp hnw
            right; exact ⟨ht1_gw, Or.inl hq.2.2.2.1⟩
          · left
            refine ⟨by dsimp [outboxOf]; rw [hob_ne "t1" ht]; exact hq.1,
              fun h => hq.2.1 ((hif_mem "s1").mp h).1, hq.2.2.1, hq.2.2.2.1, fun hs1q => ?_⟩
            by_cases hs : "s1" = c
            · subst hs; dsimp [outboxOf] at hs1q; rw [hob_eq] at hs1q; simp at hs1q
            · dsimp [outboxOf] at hs1q ⊢; rw [hob_ne "s1" hs] at hs1q; rw [hob_ne "t1" ht, hob_ne "s1" hs]
              exact hq.2.2.2.2 hs1q
        · right; exact hg
      card_epoch_valid := inv.card_epoch_valid
      approval_sync := inv.approval_sync
    }
  · dsimp only [removeOutbox]
    have hw' := hw_ok rfl
    refine {
      outbox_dom := hob_dom
      gw_dom := inv.gw_dom
      nextSeq_pos := inv.nextSeq_pos
      outbox_seq := fun k hk hq => by
        by_cases heq : k = c
        · subst heq; dsimp [outboxOf] at hq; rw [hob_eq] at hq; simp at hq
        · dsimp [outboxOf] at hq ⊢; rw [hob_ne k heq] at hq ⊢; exact inv.outbox_seq k hk hq
      t1_never_rejected := by
        by_cases heq : "t1" = c
        · subst heq; dsimp [outboxOf]; rw [hob_eq]; decide
        · dsimp [outboxOf]; rw [hob_ne "t1" heq]; exact inv.t1_never_rejected
      inflight_valid := fun k hk => by
        obtain ⟨hki, hne⟩ := (hif_mem k).mp hk
        have h1 := inv.inflight_valid k hki
        dsimp [outboxOf]; rw [hob_ne k hne]; exact h1
      straggler_valid := fun k hk => by
        have h1 := inv.straggler_valid k hk
        by_cases heq : k = c
        · subst heq; exact absurd hk hw'.1
        · dsimp [outboxOf]; rw [hob_ne k heq]; exact h1
      gw_attempted := fun k hk hgw => by
        by_cases heq : k = c
        · subst heq; exact absurd hw'.2 hgw
        · dsimp [outboxOf]; rw [hob_ne k heq]; exact inv.gw_attempted k hk hgw
      withdrawn_clean := fun k hk => by
        rcases (by simpa using hk : k ∈ s.withdrawnLocally ∨ k = c) with hold | rfl
        · have h1 := inv.withdrawn_clean k hold
          refine ⟨h1.1, ?_, fun h => h1.2.2.1 ((hif_mem k).mp h).1, h1.2.2.2.1, h1.2.2.2.2⟩
          by_cases heq : k = c
          · subst heq; dsimp [outboxOf]; rw [hob_eq]
          · dsimp [outboxOf]; rw [hob_ne k heq]; exact h1.2.1
        · refine ⟨hc, by dsimp [outboxOf]; rw [hob_eq], fun h => ((hif_mem k).mp h).2 rfl, hw'.1, hw'.2⟩
      gwOrder_valid := inv.gwOrder_valid
      gwOrder_mem := inv.gwOrder_mem
      queued_order_blocks_s1 := fun h1 h2 h3 => by
        by_cases ht : "t1" = c
        · subst ht; dsimp [outboxOf] at h1; rw [hob_eq] at h1; simp at h1
        · by_cases hs : "s1" = c
          · subst hs; dsimp [outboxOf] at h2; rw [hob_eq] at h2; simp at h2
          · dsimp [outboxOf] at h1 h2 h3; rw [hob_ne "t1" ht] at h1 h3; rw [hob_ne "s1" hs] at h2 h3
            have hprev := inv.queued_order_blocks_s1 h1 h2 h3
            exact ⟨fun h => hprev.1 ((hif_mem "s1").mp h).1, hprev.2.1, hprev.2.2⟩
      t1_preceded_blocks_s1 := fun hp hnw => by
        have hnw_old : "t1" ∉ s.withdrawnLocally := fun h => hnw (by simp [h])
        have ht_ne_c : "t1" ≠ c := fun heq => hnw (by simp [heq])
        rcases inv.t1_preceded_blocks_s1 hp hnw_old with hq | hg
        · left
          refine ⟨by dsimp [outboxOf]; rw [hob_ne "t1" ht_ne_c]; exact hq.1,
            fun h => hq.2.1 ((hif_mem "s1").mp h).1, hq.2.2.1, hq.2.2.2.1, fun hs1q => ?_⟩
          by_cases hs : "s1" = c
          · subst hs; dsimp [outboxOf] at hs1q; rw [hob_eq] at hs1q; simp at hs1q
          · dsimp [outboxOf] at hs1q ⊢; rw [hob_ne "s1" hs] at hs1q; rw [hob_ne "t1" ht_ne_c, hob_ne "s1" hs]
            exact hq.2.2.2.2 hs1q
        · right; exact hg
      card_epoch_valid := inv.card_epoch_valid
      approval_sync := inv.approval_sync
    }

/-- 网关把已在账本中为 `"pending"` 的 `c` 标为 `"cancelled"` 时保持 `Inv`。 -/
theorem Inv.cancel_gw_pending {s : State_} (inv : Inv s) {c : String}
    (hc : c = "t1" ∨ c = "s1") (hpend : gwOf s c = "pending") :
    Inv { s with gwLedger := Map.put s.gwLedger c "cancelled" } := by
  set gl' := Map.put s.gwLedger c "cancelled"
  have hdom' : ∀ k, k ∈ gl' ↔ k = "t1" ∨ k = "s1" ∨ k = "a1" := fun k => by
    simp only [gl', Map.mem_put, inv.gw_dom]; rcases hc with rfl | rfl <;> grind
  have hget_eq : Map.get gl' c = "cancelled" := by simp [gl', Map.get_put]
  have hget_ne : ∀ k, k ≠ c → Map.get gl' k = gwOf s k := fun k hne => by
    simp [gl', Map.get_put, gwOf, hne.symm]
  have hne_abs : gwOf s c ≠ "absent" := by rw [hpend]; decide
  have hc_ne_a1 : c ≠ "a1" := by rcases hc with rfl | rfl <;> decide
  refine {
    outbox_dom := inv.outbox_dom
    gw_dom := hdom'
    nextSeq_pos := inv.nextSeq_pos
    outbox_seq := inv.outbox_seq
    t1_never_rejected := inv.t1_never_rejected
    inflight_valid := inv.inflight_valid
    straggler_valid := inv.straggler_valid
    gw_attempted := fun k hk hgw => by
      by_cases heq : k = c
      · subst heq; exact inv.gw_attempted k hk hne_abs
      · dsimp [gwOf] at hgw; rw [hget_ne k heq] at hgw; exact inv.gw_attempted k hk hgw
    withdrawn_clean := fun k hk => by
      have h1 := inv.withdrawn_clean k hk
      have hne : k ≠ c := fun heq => hne_abs (heq ▸ h1.2.2.2.2)
      exact ⟨h1.1, h1.2.1, h1.2.2.1, h1.2.2.2.1, by dsimp [gwOf]; rw [hget_ne k hne]; exact h1.2.2.2.2⟩
    gwOrder_valid := inv.gwOrder_valid
    gwOrder_mem := fun k => by
      rw [inv.gwOrder_mem k]
      by_cases heq : k = c
      · subst heq; simp [gwOf, hget_eq, hne_abs]
      · simp [gwOf, hget_ne k heq]
    queued_order_blocks_s1 := fun h1 h2 h3 => by
      have hprev := inv.queued_order_blocks_s1 h1 h2 h3
      have hne : "s1" ≠ c := fun heq => hne_abs (heq ▸ hprev.2.2)
      exact ⟨hprev.1, hprev.2.1, by dsimp [gwOf]; rw [hget_ne "s1" hne]; exact hprev.2.2⟩
    t1_preceded_blocks_s1 := fun hp hnw => by
      rcases inv.t1_preceded_blocks_s1 hp hnw with hq | hg
      · left
        have hne : "s1" ≠ c := fun heq => hne_abs (heq ▸ hq.2.2.2.1)
        exact ⟨hq.1, hq.2.1, hq.2.2.1, by dsimp [gwOf]; rw [hget_ne "s1" hne]; exact hq.2.2.2.1, hq.2.2.2.2⟩
      · right
        have ht1' : Map.get gl' "t1" ≠ "absent" := by
          by_cases heq : "t1" = c
          · subst heq; rw [hget_eq]; decide
          · rw [hget_ne "t1" heq]; exact hg.1
        refine ⟨ht1', ?_⟩
        rcases hg.2 with hs1_abs | hlt
        · left
          have hne : "s1" ≠ c := fun heq => hne_abs (heq ▸ hs1_abs)
          dsimp [gwOf]; rw [hget_ne "s1" hne]; exact hs1_abs
        · right; exact hlt
    card_epoch_valid := inv.card_epoch_valid
    approval_sync := by dsimp [gwOf]; rw [hget_ne "a1" hc_ne_a1.symm]; exact inv.approval_sync
  }

theorem reachable_inv : ∀ {RESTARTS LOSSES TTL_ADVANCES} (th : Theory RESTARTS LOSSES TTL_ADVANCES) s,
    (relationalTransitionSystem RESTARTS LOSSES TTL_ADVANCES).reachable th s → Inv s.s := by
  refine reachable_induction (fun _ s => Inv s.s) (fun _ _ _ h => ?_) (fun _ s _ _ inv h => ?_)
  · cases h; exact Inv.initial
  · cases h
    case LoseConnection =>
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind
    case Restart =>
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind
    case AdvancePastStopTtl =>
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind
    case RotateCard =>
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind
    case Reconnect =>
      dsimp only
      apply Inv.pump_preserves
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind
    case StragglerArrives c hc hmem =>
      have hst := inv.straggler_valid c hmem
      have hnw : c ∉ s.s.withdrawnLocally := fun hw => (inv.withdrawn_clean c hw).2.2.2.1 hmem
      have hreg : Inv (gwRegister s.s c) := inv.gwRegister_preserves hst.1 hst.2 hnw (fun heq => by
        subst heq
        refine ⟨fun h1 h2 h3 => (inv.queued_order_blocks_s1 h1 h2 h3).2.1 hmem,
          fun hp hnw1 => ?_⟩
        rcases inv.t1_preceded_blocks_s1 hp hnw1 with hq | hg
        · exact absurd hmem hq.2.2.1
        · exact hg.1)
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := hreg
      constructor <;> grind
    case EnqueueOutbox c hc habs hnw hgw hns =>
      dsimp only
      apply Inv.pump_preserves
      have hc' : c = "t1" ∨ c = "s1" := by simpa [OUTBOX_CMDS] using hc
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind [OUTBOX_CMDS]
    case GatewayAccept c hc hif =>
      dsimp only
      apply Inv.pump_preserves
      have hif' := inv.inflight_valid c hif
      have hnw : c ∉ s.s.withdrawnLocally := fun hw => (inv.withdrawn_clean c hw).2.2.1 hif
      have hreg : Inv (gwRegister s.s c) := inv.gwRegister_preserves hif'.1 (Or.inr hif'.2.2) hnw (fun heq => by
        subst heq
        refine ⟨fun h1 h2 h3 => (inv.queued_order_blocks_s1 h1 h2 h3).1 hif,
          fun hp hnw1 => ?_⟩
        rcases inv.t1_preceded_blocks_s1 hp hnw1 with hq | hg
        · exact absurd hif hq.2.1
        · exact hg.1)
      have hgw_c : gwOf (gwRegister s.s c) c ≠ "absent" := by
        unfold gwRegister
        by_cases habs : Map.get s.s.gwLedger c = "absent"
        · simp only [habs, ne_eq, not_true_eq_false, decide_false, Bool.false_eq_true, ↓reduceIte, gwOf, Map.get_put]
          split <;> decide
        · simp [habs, gwOf]
      exact hreg.removeOutbox_preserves hif'.1 (addWithdrawn := false)
        (fun heq _ _ _ => heq ▸ hgw_c) (fun h => by cases h)
    case Withdraw_0 c hc hq hna =>
      have hc' : c = "t1" ∨ c = "s1" := by simpa [OUTBOX_CMDS] using hc
      dsimp only
      apply Inv.pump_preserves
      have hnst : c ∉ s.s.stragglers := fun h => by
        rcases (inv.straggler_valid c h).2 with ha | hat
        · exact absurd (ha.symm.trans hq) (by decide)
        · exact absurd (hat.symm.trans (by simpa using hna)) (by decide)
      have hngw : gwOf s.s c = "absent" := by
        by_contra hne
        rcases inv.gw_attempted c hc' hne with ha | hat
        · exact absurd (ha.symm.trans hq) (by decide)
        · exact absurd (hat.symm.trans (by simpa using hna)) (by decide)
      exact inv.removeOutbox_preserves hc' (addWithdrawn := true)
        (fun _ h => by cases h) (fun _ => ⟨hnst, hngw⟩)
    case Withdraw_1 c hc _ hrej =>
      have hc' : c = "t1" ∨ c = "s1" := by simpa [OUTBOX_CMDS] using hc
      dsimp only
      apply Inv.pump_preserves
      have hcs1 : c = "s1" := by
        rcases hc' with rfl | rfl
        · exact absurd hrej inv.t1_never_rejected
        · rfl
      exact inv.removeOutbox_preserves hc' (addWithdrawn := false)
        (fun heq => absurd (heq.symm.trans hcs1) (by decide)) (fun h => by cases h)
    case Withdraw_2 c hc _ _ _ _ hpend =>
      have hc' : c = "t1" ∨ c = "s1" := by simpa [OUTBOX_CMDS] using hc
      exact inv.cancel_gw_pending hc' hpend
    case ApproveAttempt_0 =>
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind
    case ApproveAttempt_1 => exact inv
    case ApproveAttempt_2 =>
      obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind
    case ApproveAttempt_3 =>
      have hep : s.s.cardEpoch = 1 := by grind
      have habs : gwOf s.s "a1" = "absent" ∧ s.s.approvalExecs = 0 := by
        have := inv.approval_sync
        grind
      dsimp only
      exact inv.commit_approval habs.1 habs.2 hep (Or.inl rfl)
        (conn' := false) (if' := Set.ofList []) (str' := Set.union s.s.stragglers s.s.inFlight)
        (losses' := s.s.lossesLeft - 1)
        (fun _ h => by simp at h) (fun _ h => by simpa using h)
    case ApproveAttempt_4 =>
      have hep : s.s.cardEpoch = 1 := by grind
      have habs : gwOf s.s "a1" = "absent" ∧ s.s.approvalExecs = 0 := by
        have := inv.approval_sync
        grind
      dsimp only
      exact inv.commit_approval habs.1 habs.2 hep (Or.inr rfl)
        (conn' := s.s.connected) (if' := s.s.inFlight) (str' := s.s.stragglers) (losses' := s.s.lossesLeft)
        (fun _ h => h) (fun _ h => Or.inl h)

theorem withdrawnNeverReachesGateway_holds : holds% withdrawnNeverReachesGateway := by
  intro _ _ _ th s h
  have inv := (reachable_inv th s h).withdrawn_clean
  have hgoal : ∀ c ∈ OUTBOX_CMDS, c ∈ s.s.withdrawnLocally → gwOf s.s c = "absent" := by
    intro c _ hw; exact (inv c hw).2.2.2.2
  simp [withdrawnNeverReachesGateway]
  exact hgoal

theorem attemptedNeverForgotten_holds : holds% attemptedNeverForgotten := by
  intro _ _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : ∀ c ∈ OUTBOX_CMDS,
      (c ∈ s.s.stragglers ∨ gwOf s.s c ≠ "absent") → (outboxOf s.s c).status ≠ "absent" →
      (outboxOf s.s c).attempted = true := by
    intro c hc h1 h2
    have hmem : c = "t1" ∨ c = "s1" := by simpa [OUTBOX_CMDS] using hc
    rcases h1 with hs | hg
    · have := (inv.straggler_valid c hs).2; grind
    · have := inv.gw_attempted c hmem hg; grind
  simp [attemptedNeverForgotten]
  exact hgoal

theorem stopNeverOvertakesTarget_holds : holds% stopNeverOvertakesTarget := by
  intro _ _ _ th s h
  have inv := (reachable_inv th s h).t1_preceded_blocks_s1
  have hgoal : s.s.t1PrecededS1 = true → "t1" ∉ s.s.withdrawnLocally → gwOf s.s "s1" ≠ "absent" →
      gwOf s.s "t1" ≠ "absent" ∧ indexIn s.s.gwOrder "t1" < indexIn s.s.gwOrder "s1" := by
    intro h1 h2 h3
    rcases inv h1 h2 with hq | hg
    · exact absurd hq.2.2.2.1 h3
    · rcases hg.2 with hne | hlt
      · exact absurd hne h3
      · exact ⟨hg.1, hlt⟩
  simp [stopNeverOvertakesTarget]
  exact hgoal

theorem stopWaitsForQueuedTarget_holds : holds% stopWaitsForQueuedTarget := by
  intro _ _ _ th s h
  have inv := (reachable_inv th s h).queued_order_blocks_s1
  have hgoal : (outboxOf s.s "t1").status = "queued" → (outboxOf s.s "s1").status = "queued" →
      (outboxOf s.s "t1").seq < (outboxOf s.s "s1").seq → gwOf s.s "s1" = "absent" :=
    fun h1 h2 h3 => (inv h1 h2 h3).2.2
  simp [stopWaitsForQueuedTarget]
  exact hgoal

theorem approvalAtMostOnce_holds : holds% approvalAtMostOnce := by
  intro _ _ _ th s h
  have inv := (reachable_inv th s h).approval_sync
  have hgoal : s.s.approvalExecs ≤ 1 := by omega
  simp [approvalAtMostOnce]
  exact hgoal

theorem approvalNeverHitsWrongEpoch_holds : holds% approvalNeverHitsWrongEpoch := by
  intro _ _ _ th s h
  have inv := (reachable_inv th s h).approval_sync
  have hgoal : s.s.appliedEpoch = 0 ∨ s.s.appliedEpoch = 1 := by omega
  simp [approvalNeverHitsWrongEpoch]
  exact hgoal

theorem approvalCommittedIsTrue_holds : holds% approvalCommittedIsTrue := by
  intro _ _ _ th s h
  have inv := (reachable_inv th s h).approval_sync
  have hgoal : s.s.approval.status = "committed" → gwOf s.s "a1" = "committed" := by
    intro hc; rcases inv with h0 | h1
    · exact absurd hc h0.2.2.2
    · exact h1.2.1
  simp [approvalCommittedIsTrue]
  exact hgoal
