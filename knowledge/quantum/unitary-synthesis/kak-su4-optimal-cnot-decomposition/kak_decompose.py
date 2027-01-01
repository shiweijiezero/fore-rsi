# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Exact SU(4) Cartan KAK / Magic-Basis Weyl Chamber decomposition in pure NumPy."""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

__all__ = [
    "KakDecomposition",
    "canonical_interaction_matrix",
    "kak_decompose_u4",
    "minimal_cnot_count",
]

_MAGIC = np.array(
    [
        [1.0, 0.0, 0.0, 1.0j],
        [0.0, 1.0j, 1.0, 0.0],
        [0.0, 1.0j, -1.0, 0.0],
        [1.0, 0.0, 0.0, -1.0j],
    ],
    dtype=np.complex128,
) / math.sqrt(2.0)

_MAGIC_DAG = _MAGIC.conj().T

_I2 = np.eye(2, dtype=np.complex128)
_X = np.array([[0.0, 1.0], [1.0, 0.0]], dtype=np.complex128)
_Y = np.array([[0.0, -1.0j], [1.0j, 0.0]], dtype=np.complex128)
_Z = np.array([[1.0, 0.0], [0.0, -1.0]], dtype=np.complex128)

_XX = np.kron(_X, _X)
_YY = np.kron(_Y, _Y)
_ZZ = np.kron(_Z, _Z)

# Magic-basis diagonal signs of (XX, YY, ZZ):
#   M^dag (XX) M = diag(+1, +1, -1, -1)
#   M^dag (YY) M = diag(-1, +1, -1, +1)
#   M^dag (ZZ) M = diag(+1, -1, -1, +1)
_PAULI_SIGN_MATRIX = np.array(
    [
        [1.0, -1.0, 1.0],
        [1.0, 1.0, -1.0],
        [-1.0, -1.0, -1.0],
        [-1.0, 1.0, 1.0],
    ],
    dtype=np.float64,
)

# Local Clifford conjugations that permute or sign-flip (XX, YY, ZZ)
_S_GATE = np.array([[1.0, 0.0], [0.0, 1.0j]], dtype=np.complex128)
_H_GATE = np.array([[1.0, 1.0], [1.0, -1.0]], dtype=np.complex128) / math.sqrt(2.0)
_SH_GATE = _S_GATE @ _H_GATE


@dataclass(frozen=True, slots=True)
class KakDecomposition:
    """Canonical Cartan KAK factorization U = exp(i * global_phase) * (a1 kron a2) @ exp(i*(a XX + b YY + c ZZ)) @ (b1 kron b2)."""

    global_phase: float
    a1: np.ndarray
    a2: np.ndarray
    b1: np.ndarray
    b2: np.ndarray
    a: float
    b: float
    c: float
    min_cnots: int

    def reconstruct(self) -> np.ndarray:
        """Reconstruct the full 4x4 unitary matrix from the KAK factors."""
        left = np.kron(self.a1, self.a2)
        mid = canonical_interaction_matrix(self.a, self.b, self.c)
        right = np.kron(self.b1, self.b2)
        return np.exp(1.0j * self.global_phase) * (left @ mid @ right)


def canonical_interaction_matrix(a: float, b: float, c: float) -> np.ndarray:
    """Compute exp(i * (a X kron X + b Y kron Y + c Z kron Z)) exactly."""
    phases = _PAULI_SIGN_MATRIX @ np.array([a, b, c], dtype=np.float64)
    return _MAGIC @ np.diag(np.exp(1.0j * phases)) @ _MAGIC_DAG


def minimal_cnot_count(a: float, b: float, c: float, *, tol: float = 1e-9) -> int:
    """Return exact minimal CNOT count (0, 1, 2, or 3) for Weyl coordinates pi/4 >= a >= b >= |c|."""
    if abs(a) <= tol and abs(b) <= tol and abs(c) <= tol:
        return 0
    if abs(a - math.pi / 4.0) <= tol and abs(b) <= tol and abs(c) <= tol:
        return 1
    if abs(c) <= tol:
        return 2
    return 3


def _joint_real_diagonalize(w_sym: np.ndarray) -> np.ndarray:
    """Find a real orthogonal Q in SO(4) that simultaneously diagonalizes Re(W) and Im(W)."""
    real_part = 0.5 * (w_sym.real + w_sym.real.T)
    imag_part = 0.5 * (w_sym.imag + w_sym.imag.T)

    # First diagonalize a generic combination; then refine any degenerate subspaces.
    _, q = np.linalg.eigh(real_part + 0.371913 * imag_part)
    # Check off-diagonal residual in both Re(W) and Im(W); if degenerate, refine directly.
    for mat in (real_part, imag_part):
        transformed = q.T @ mat @ q
        off_diag = transformed - np.diag(np.diag(transformed))
        if np.linalg.norm(off_diag) > 1e-9:
            vals, vecs = np.linalg.eigh(real_part)
            groups: list[list[int]] = []
            for idx in range(4):
                if groups and abs(vals[idx] - vals[groups[-1][0]]) < 1e-7:
                    groups[-1].append(idx)
                else:
                    groups.append([idx])
            cols: list[np.ndarray] = []
            for grp in groups:
                sub = vecs[:, grp]
                if len(grp) > 1:
                    _, sub_rot = np.linalg.eigh(sub.T @ imag_part @ sub)
                    sub = sub @ sub_rot
                for j in range(sub.shape[1]):
                    cols.append(sub[:, j])
            q = np.column_stack(cols)
            break

    if np.linalg.det(q) < 0.0:
        q[:, 0] = -q[:, 0]
    return q


def _factor_kronecker_su2(u_local: np.ndarray) -> tuple[np.ndarray, np.ndarray, float]:
    """Factor u_local = exp(i * phase) * (u1 kron u2) with u1, u2 in SU(2)."""
    reshaped = u_local.reshape(2, 2, 2, 2).transpose(0, 2, 1, 3).reshape(4, 4)
    u_svd, s_svd, vh_svd = np.linalg.svd(reshaped)
    if s_svd[0] < 1e-12:
        raise ValueError("Input matrix is not a unitary Kronecker product.")
    scale = math.sqrt(s_svd[0])
    u1 = (u_svd[:, 0] * scale).reshape(2, 2)
    u2 = (vh_svd[0, :] * scale).reshape(2, 2)

    # Project each factor onto SU(2) and absorb determinants into global phase.
    det1 = np.linalg.det(u1)
    det2 = np.linalg.det(u2)
    p1 = 0.5 * math.atan2(det1.imag, det1.real)
    p2 = 0.5 * math.atan2(det2.imag, det2.real)
    u1 = u1 * np.exp(-1.0j * p1)
    u2 = u2 * np.exp(-1.0j * p2)
    # Polar re-unitarization for machine-precision orthogonality
    u1_u, _, u1_vh = np.linalg.svd(u1)
    u2_u, _, u2_vh = np.linalg.svd(u2)
    u1 = u1_u @ u1_vh
    u2 = u2_u @ u2_vh
    # Re-enforce det == +1
    d1 = np.linalg.det(u1)
    d2 = np.linalg.det(u2)
    u1 *= np.exp(-0.5j * math.atan2(d1.imag, d1.real))
    u2 *= np.exp(-0.5j * math.atan2(d2.imag, d2.real))

    recon = np.kron(u1, u2)
    overlap = np.vdot(recon, u_local)
    phase = math.atan2(overlap.imag, overlap.real)
    return u1, u2, phase


def _canonicalize_weyl(
    a1: np.ndarray,
    a2: np.ndarray,
    b1: np.ndarray,
    b2: np.ndarray,
    a: float,
    b: float,
    c: float,
    phase: float,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, float, float, float, float]:
    """Fold interaction coordinates (a, b, c) into the canonical Weyl chamber pi/4 >= a >= b >= |c|."""
    coords = [a, b, c]

    def apply_local(l1: np.ndarray, l2: np.ndarray, r1: np.ndarray, r2: np.ndarray) -> None:
        nonlocal a1, a2, b1, b2
        a1 = a1 @ l1
        a2 = a2 @ l2
        b1 = r1 @ b1
        b2 = r2 @ b2

    def wrap_half_pi() -> None:
        nonlocal phase
        # exp(i * pi/2 * P kron P) = i * (P kron P)
        paulis = (_X, _Y, _Z)
        for idx in range(3):
            while coords[idx] > math.pi / 4.0 + 1e-12:
                coords[idx] -= math.pi / 2.0
                apply_local(paulis[idx], paulis[idx], _I2, _I2)
                phase += math.pi / 2.0
            while coords[idx] < -math.pi / 4.0 - 1e-12:
                coords[idx] += math.pi / 2.0
                apply_local(paulis[idx], paulis[idx], _I2, _I2)
                phase -= math.pi / 2.0

    # Local Cliffords on both qubits permute axes:
    #   S^dag (X, Y, Z) S = (-Y, X, Z) -> swaps |a|, |b|
    #   H (X, Y, Z) H     = (Z, -Y, X) -> swaps |a|, |c|
    #   (I kron Z) flips (X kron X, Y kron Y) signs; (I kron X) flips (Y kron Y, Z kron Z) signs.
    for _ in range(16):
        wrap_half_pi()
        # Sort by descending absolute value
        if abs(coords[0]) < abs(coords[1]) - 1e-12:
            # S_dag @ (a XX + b YY + c ZZ) @ S = b XX + a YY + c ZZ
            coords[0], coords[1] = coords[1], coords[0]
            apply_local(_S_GATE, _S_GATE, _S_GATE.conj().T, _S_GATE.conj().T)
        if abs(coords[1]) < abs(coords[2]) - 1e-12:
            # R_x(pi/2): (X, Y, Z) -> (X, Z, -Y), so on both qubits (XX, YY, ZZ) -> (XX, ZZ, YY)
            rx_half = (_I2 - 1.0j * _X) / math.sqrt(2.0)
            coords[1], coords[2] = coords[2], coords[1]
            apply_local(rx_half, rx_half, rx_half.conj().T, rx_half.conj().T)
        if abs(coords[0]) < abs(coords[1]) - 1e-12:
            coords[0], coords[1] = coords[1], coords[0]
            apply_local(_S_GATE, _S_GATE, _S_GATE.conj().T, _S_GATE.conj().T)

        # Make a >= 0 and b >= 0 by flipping pairs of signs
        if coords[0] < -1e-12:
            coords[0], coords[1] = -coords[0], -coords[1]
            apply_local(_I2, _Z, _I2, _Z)
        if coords[1] < -1e-12:
            coords[1], coords[2] = -coords[1], -coords[2]
            apply_local(_I2, _X, _I2, _X)

        # Boundary reflection: when a == pi/4 and c < 0, shift a -> -pi/4 then flip (a, c)
        if abs(coords[0] - math.pi / 4.0) <= 1e-12 and coords[2] < -1e-12:
            coords[0] -= math.pi / 2.0
            apply_local(_X, _X, _I2, _I2)
            phase += math.pi / 2.0
            coords[0], coords[2] = -coords[0], -coords[2]
            apply_local(_I2, _Y, _I2, _Y)

        if (
            coords[0] <= math.pi / 4.0 + 1e-11
            and coords[0] >= coords[1] - 1e-11
            and coords[1] >= abs(coords[2]) - 1e-11
            and not (abs(coords[0] - math.pi / 4.0) <= 1e-11 and coords[2] < -1e-11)
        ):
            break

    # Clean tiny numerical zeros
    cleaned = [0.0 if abs(v) < 1e-12 else v for v in coords]
    phase = math.atan2(math.sin(phase), math.cos(phase))
    return a1, a2, b1, b2, cleaned[0], cleaned[1], cleaned[2], phase


def kak_decompose_u4(unitary: np.ndarray, *, tol: float = 1e-9) -> KakDecomposition:
    """Compute exact Cartan KAK decomposition of an arbitrary 4x4 unitary matrix."""
    u = np.asarray(unitary, dtype=np.complex128)
    if u.shape != (4, 4):
        raise ValueError(f"Expected a 4x4 matrix, got shape {u.shape}.")
    if np.linalg.norm(u.conj().T @ u - np.eye(4)) > 1e-7:
        raise ValueError("Input matrix is not unitary within tolerance 1e-7.")

    det_u = np.linalg.det(u)
    global_phase = 0.25 * math.atan2(det_u.imag, det_u.real)
    u_su4 = u * np.exp(-1.0j * global_phase)

    u_magic = _MAGIC_DAG @ u_su4 @ _MAGIC
    w_sym = u_magic.T @ u_magic
    q_r = _joint_real_diagonalize(w_sym)

    eig_diag = np.diag(q_r.T @ w_sym @ q_r)
    half_angles = 0.5 * np.angle(eig_diag)
    # Enforce sum(half_angles) == 0 (mod 2*pi) and det(q_l) == +1
    d_mat = np.diag(np.exp(1.0j * half_angles))
    q_l = u_magic @ q_r @ d_mat.conj()
    if np.linalg.det(q_l).real < 0.0:
        half_angles[0] += math.pi
        d_mat = np.diag(np.exp(1.0j * half_angles))
        q_l = u_magic @ q_r @ d_mat.conj()

    # Keep q_l strictly real orthogonal in SO(4)
    q_l_real = q_l.real
    ql_u, _, ql_vh = np.linalg.svd(q_l_real)
    q_l_orth = ql_u @ ql_vh
    if np.linalg.det(q_l_orth) < 0.0:
        q_l_orth[:, 0] = -q_l_orth[:, 0]
        half_angles[0] += math.pi

    # Solve _PAULI_SIGN_MATRIX @ [a, b, c] = half_angles (mod 2*pi) up to global phase
    mean_angle = float(np.mean(half_angles))
    global_phase += mean_angle
    shifted = half_angles - mean_angle
    raw_abc = 0.25 * (_PAULI_SIGN_MATRIX.T @ shifted)

    left_local = _MAGIC @ q_l_orth @ _MAGIC_DAG
    right_local = _MAGIC @ q_r.T @ _MAGIC_DAG
    a1, a2, p_left = _factor_kronecker_su2(left_local)
    b1, b2, p_right = _factor_kronecker_su2(right_local)
    global_phase += p_left + p_right

    a1, a2, b1, b2, a, b, c, global_phase = _canonicalize_weyl(
        a1, a2, b1, b2, float(raw_abc[0]), float(raw_abc[1]), float(raw_abc[2]), global_phase
    )

    # Align final global phase against original unitary
    mid = canonical_interaction_matrix(a, b, c)
    recon = np.kron(a1, a2) @ mid @ np.kron(b1, b2)
    overlap = np.vdot(recon, u)
    global_phase = math.atan2(overlap.imag, overlap.real)

    return KakDecomposition(
        global_phase=global_phase,
        a1=a1,
        a2=a2,
        b1=b1,
        b2=b2,
        a=a,
        b=b,
        c=c,
        min_cnots=minimal_cnot_count(a, b, c, tol=tol),
    )
