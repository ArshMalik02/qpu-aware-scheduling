"""Tests for the workload generator. Run: python3 -m unittest -v (from workload/)."""

import json
import tempfile
import unittest
from pathlib import Path

import gen


class GenTests(unittest.TestCase):
    def manifest_bytes(self, seed):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "m.json"
            gen.main(["--seed", str(seed), "--manifest", str(p)])
            return p.read_bytes()

    def test_same_seed_same_manifest(self):
        self.assertEqual(self.manifest_bytes(1), self.manifest_bytes(1))

    def test_different_seed_different_manifest(self):
        self.assertNotEqual(self.manifest_bytes(1), self.manifest_bytes(2))

    def test_job_shapes(self):
        m = json.loads(self.manifest_bytes(1))
        self.assertTrue(m["simulated"] and m["assumed"])
        self.assertEqual({j["type"] for j in m["jobs"]}, {"qpu", "hybrid", "classical"})
        arrivals = [j["arrival_s"] for j in m["jobs"]]
        self.assertEqual(arrivals, sorted(arrivals))
        self.assertTrue(all(0 < a < m["duration_min"] * 60 for a in arrivals))
        for j in m["jobs"]:
            args = gen.sbatch_args(j, "/tmp/out")
            self.assertIn("--mem=500M", args)
            self.assertEqual("--gres=qpu:1" in args, j["type"] != "classical")

    def test_time_limits(self):
        for seed in range(1, 6):
            m = json.loads(self.manifest_bytes(seed))
            for j in m["jobs"]:
                self.assertLess(j["hold_s"], j["limit_s"])
                self.assertLessEqual(j["limit_s"], j["slurm_limit_s"])
                self.assertEqual(j["slurm_limit_s"] % 60, 0)
                self.assertEqual((j["limit_s"], j["slurm_limit_s"]), gen.limit_for(j["hold_s"]))
                args = gen.sbatch_args(j, "/tmp/out")
                t = [x for x in args if x.startswith("--time=")]
                self.assertEqual(t, [gen.time_arg(j["limit_s"])])
                mm, ss = t[0][len("--time="):].split(":")
                self.assertEqual(int(mm) * 60 + int(ss), j["limit_s"])

    def test_limit_examples(self):
        self.assertEqual(gen.limit_for(10.0), (45, 60))     # ceil(15)+30
        self.assertEqual(gen.limit_for(240.0), (390, 420))  # max hold -> 6:30, Slurm 7:00
        self.assertEqual(gen.time_arg(390), "--time=06:30")

    def test_hold_qpu_only_holds_qpu_jobs(self):
        m = json.loads(self.manifest_bytes(1))
        for j in m["jobs"]:
            self.assertEqual("--hold" in gen.sbatch_args(j, "/tmp/o", hold_qpu=True), j["qpu"])
            self.assertNotIn("--hold", gen.sbatch_args(j, "/tmp/o"))



class LicenseRequestTests(unittest.TestCase):
    """--qpu-request license: Slurm 26.11 HRES licenses, one QPU per job, round-robin."""

    def test_round_robin_over_qpu_jobs_only(self):
        m = gen.make_manifest(1, 30, 1.5)
        lic = gen.license_for(m)
        qjobs = [j for j in m["jobs"] if j["qpu"]]
        self.assertEqual(set(lic), {j["idx"] for j in qjobs})
        self.assertEqual([lic[j["idx"]] for j in qjobs][:4], ["qpu0", "qpu1", "qpu0", "qpu1"])
        counts = [list(lic.values()).count(q) for q in gen.QPU_LICENSES]
        self.assertLessEqual(abs(counts[0] - counts[1]), 1)
        self.assertEqual(lic, gen.license_for(gen.make_manifest(1, 30, 1.5)))  # deterministic

    def test_sbatch_args_license_vs_gres(self):
        m = gen.make_manifest(1, 30, 1.5)
        q = next(j for j in m["jobs"] if j["qpu"])
        c = next(j for j in m["jobs"] if not j["qpu"])
        a_gres = gen.sbatch_args(q, "/o")
        a_lic = gen.sbatch_args(q, "/o", license="qpu1")
        self.assertIn("--gres=qpu:1", a_gres)
        self.assertIn("--licenses=qpu1:1", a_lic)
        self.assertNotIn("--gres=qpu:1", a_lic)
        self.assertEqual([x for x in a_lic if x != "--licenses=qpu1:1"],
                         [x for x in a_gres if x != "--gres=qpu:1"])
        self.assertEqual(gen.sbatch_args(c, "/o", license="qpu0"), gen.sbatch_args(c, "/o"))  # classical untouched


class GresAndLicenseTests(unittest.TestCase):
    """--qpu-request gres+license (predictive-pinned): GRES + the round-robin license, held."""

    def test_both_requests_and_hold(self):
        m = gen.make_manifest(1, 30, 1.5)
        lic = gen.license_for(m)
        q = next(j for j in m["jobs"] if j["qpu"])
        a = gen.sbatch_args(q, "/o", hold_qpu=True, license=lic[q["idx"]], gres_too=True)
        self.assertIn("--gres=qpu:1", a)
        self.assertIn(f"--licenses={lic[q['idx']]}:1", a)
        self.assertIn("--hold", a)
        # license-only (hres/reservations) never holds and has no GRES
        b = gen.sbatch_args(q, "/o", hold_qpu=True, license=lic[q["idx"]])
        self.assertNotIn("--gres=qpu:1", b)
        self.assertNotIn("--hold", b)

    def test_same_pinning_as_license_mode(self):
        m = gen.make_manifest(2, 30, 1.5)
        lic = gen.license_for(m)
        for j in m["jobs"]:
            a = gen.sbatch_args(j, "/o", hold_qpu=True, license=lic.get(j["idx"]), gres_too=True)
            b = gen.sbatch_args(j, "/o", license=lic.get(j["idx"]))
            pick = lambda xs: [x for x in xs if x.startswith("--licenses=")]
            self.assertEqual(pick(a), pick(b))
        c = next(j for j in m["jobs"] if not j["qpu"])
        self.assertEqual(gen.sbatch_args(c, "/o", True, None, True), gen.sbatch_args(c, "/o"))  # classical untouched

if __name__ == "__main__":
    unittest.main()
