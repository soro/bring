From gpfsl.logic Require Import proofmode.
From Bring.SPSC Require Import BankGeometry SlotArray Endpoints.
Require Import iris.prelude.options.

(** Counter wrap preserves both ring periods in the power-of-two C++ layout. *)
Definition word_layout q :=
  (Z.of_nat (ring_capacity q) | counter_modulus q)%Z ∧
  (block_stride q * bank_count q | counter_modulus q)%Z.

Definition word_slot q w := payload_base q >> Z.to_nat (w mod Z.of_nat (ring_capacity q)).
Definition word_bank q w := bank_cell q (bank_index (block_stride q) (bank_count q) w).
Definition next_word q w := ((w + 1) mod counter_modulus q)%Z.

Lemma word_slot_correct q pos : valid_layout q → word_layout q →
  word_slot q (word q pos) = cell_for q pos.
Proof.
  intros (Hs & Hb & Hring & Hm & Hseg) [[k Hmul] _].
  unfold word_slot, word, cell_for, ring_slot. f_equal.
  apply Nat2Z.inj. rewrite Nat2Z.inj_mod. rewrite Z2Nat.id; last (apply Z.mod_pos_bound; nia). symmetry.
  pose proof (Z.div_mod (Z.of_nat pos) (counter_modulus q) ltac:(nia)) as Hdiv.
  replace (Z.of_nat pos) with
      ((Z.of_nat pos mod counter_modulus q) +
       (Z.of_nat pos / counter_modulus q * k) * Z.of_nat (ring_capacity q))%Z at 1
      by (rewrite Hmul in Hdiv |- *; nia).
  apply Z.mod_add. nia.
Qed.

Lemma word_bank_correct q pos : valid_layout q → word_layout q →
  word_bank q (word q pos) = bank_loc q pos.
Proof.
  intros (Hs & Hb & Hring & Hm & Hseg) [_ Hperiod].
  unfold word_bank, word, bank_loc, bank_for. f_equal.
  apply bank_index_wrapped; try assumption; nia.
Qed.

Lemma next_word_correct q pos : valid_layout q →
  next_word q (word q pos) = word q (S pos).
Proof.
  intros (Hs & Hb & Hring & Hm & Hseg).
  rewrite /next_word /word Nat2Z.inj_succ Z.add_mod_idemp_l; [done|nia].
Qed.
