From iris.proofmode Require Import proofmode.
From iris.base_logic.lib Require Import mono_nat.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import surface_iSP protocols.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankGeometry BankProtocol GuardedRead EndpointInit
  Reclamation TicketSupply SlotArray ReaderProgress.
Require Import iris.prelude.options.

(** Physical locations belong to one ring. The producer's cached write limit
    is private. [word] encodes only machine counters, never a ghost identity. *)
Record ring_layout := {
  ring_capacity : nat;
  block_stride : Z;
  bank_count : Z;
  counter_modulus : Z;
  bank_cell : Z → loc;
  payload_base : loc;
  reclaim_cell : loc;
  limit_cell : loc;
  reader_boundary : loc;
  segment_size : nat
}.
Record endpoint_names := {
  bank_names : Z → gname;
  read_supply : gname;
  reuse_supply : gname;
  reclaim_name : gname;
  progress_name : gname
}.

Definition valid_layout q :=
  (0 < block_stride q ∧ 0 < bank_count q ∧
   block_stride q * bank_count q ≤ Z.of_nat (ring_capacity q) ∧
   3 * Z.of_nat (ring_capacity q) < counter_modulus q /\
   0 < Z.of_nat (segment_size q) <= Z.of_nat (ring_capacity q))%Z.
Definition word q (n : nat) := (Z.of_nat n mod counter_modulus q)%Z.
Definition bank_for q i := bank_index (block_stride q) (bank_count q) (Z.of_nat i).
Definition bank_loc q i := bank_cell q (bank_for q i).
Definition bank_id q g i := bank_names g (bank_for q i).
Definition all_banks q g := publication_banks (bank_count q) (bank_cell q) (bank_names g).
Definition cell_for q := ring_slot (payload_base q) (ring_capacity q).

Lemma bank_for_member q g i :
  (0 < bank_count q)%Z → (bank_loc q i, bank_id q g i) ∈ all_banks q g.
Proof.
  intros Hb. apply elem_of_list_In, in_map_iff. exists (bank_for q i).
  split; first done. apply elem_of_list_In, bank_keys_member, Z.mod_pos_bound, Hb.
Qed.

Section endpoints.
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ, !ticketSupplyG Σ, !mono_natG Σ}.
  Variables (q : ring_layout) (item : nat → val) (g : endpoint_names).

  Definition initialized i : vProp Σ :=
    (dynamic_slot (read_supply g) i (cell_for q i) (item i) ∗
     publication_progress (progress_name g) (ring_capacity q) i)%I.
  Definition consumed_slot i : vProp Σ :=
    (dynamic_slot (reuse_supply g) i (cell_for q i) (item i) ∗
     retirement_progress (progress_name g) i)%I.
  Definition publication := publication_certificate (Z.of_nat (ring_capacity q))
    (bank_loc q) (bank_id q g) initialized.
  Definition retirement := reclaim_ticket (all_banks q g) consumed_slot.

  Definition writer_endpoint (pos grant : nat) : vProp Σ :=
    (⌜(grant ≤ pos ≤ grant + ring_capacity q)%nat⌝ ∗
     supply_tail (reuse_supply g) (pos - ring_capacity q)%nat ∗
     virgin_slots (cell_for q) (ring_capacity q) pos ∗
     publication_writers (all_banks q g) publication (word q) pos ∗
     completed_observations (block_stride q) (bank_count q) (bank_cell q) (bank_names g) pos ∗
     certified_prefix publication pos ∗
     (∀ i : nat, observed_bank (bank_loc q i) 0%nat (bank_id q g i)) ∗
     certified_prefix consumed_slot grant ∗
     (∃ t v, bank_reader retirement (word q) (reclaim_cell q) t grant v (reclaim_name g)) ∗
     limit_cell q ↦ #(word q (grant + ring_capacity q)%nat))%I.

  (** [cached] is the logical end obtained on the last successful poll. Keep
      its source handle even when later polls fail or the reader changes bank.
      It certifies the bound on the reclamation value sent back to the writer. *)
  Definition reader_endpoint (pos cached released : nat) : vProp Σ :=
    (⌜(released ≤ pos ≤ cached ∧ pos ≤ released + segment_size q)%nat⌝ ∗ reader_progress (progress_name g) pos ∗
     supply_tail (read_supply g) pos ∗
     certified_prefix consumed_slot pos ∗ certified_prefix publication cached ∗
     poll_floor (Z.of_nat (ring_capacity q)) (bank_loc q) (bank_id q g) cached ∗
     (∀ i : nat, initial_bank_reader (word q) publication (bank_loc q i) (bank_id q g i)) ∗
     (∃ (source : nat) t v, bank_reader publication (word q) (bank_loc q source)
          t cached v (bank_id q g source)) ∗
     (∃ t, bank_writer retirement (word q) (reclaim_cell q) t released #(word q released) (reclaim_name g)) ∗
     reader_boundary q ↦ #(word q (released + segment_size q)%nat))%I.
End endpoints.
