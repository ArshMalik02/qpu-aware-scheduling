# config/26.11/hres: Slurm 26.11 HRES setup (simulated QPUs)

| File | What | Source |
|---|---|---|
| `qrmi_hres.lua` | The vendor HRES plugin script, **unmodified** | [`qrmi-community/slurm-hres-plugins`](https://github.com/qrmi-community/slurm-hres-plugins) `containers/qrmi_hres.lua`, repo HEAD `72acb1dff2f90e5090379292101b13fc456b4c01`; the file last changed in `4786a00ea015664afec5dee92d7a103a9bcad9d9`. sha256 `ed5df5d0fa9f3544c7c0ed41f9c38d536e51d8a2f471c5405fbbd860d70627a6`. Apache-2.0 (`LICENSE.slurm-hres-plugins`). |
| `qrmi.lua` | Our stand-in for the `qrmi` Lua module the plugin loads; reads the simulated feed | this repo |
| `qrmi_config.json` | QRMI-format resource definitions: `qpu0`, `qpu1`, type `qpu-aware-feed` | this repo |
| `resources.yaml` | HRES resources `qpu0` (layer on c1) and `qpu1` (layer on c2) | this repo, after the plugin's `resources.yaml.example` |

The Dockerfile installs these only when building `SLURM_VERSION` 26.11.x. See `../../../README.md` (section "Slurm 26.11 + HRES").
