# Archived SF100 History — Intel Xeon Platinum 8369B (x86-64)

This directory archives the first five SF100 paired cold runs (`a80c653d` through `259eb758`, measured 2026-12-06 to 2026-12-08) collected on the retired x86-64 host (Intel Xeon Platinum 8369B, 16 pinned physical cores via `taskset -c 0-30:2`, 96 GiB memory limit, local NVMe).

Starting with `2928c9eb` (2026-12-09), the active benchmark series in `docs/.vitepress/data/sf100-history/` runs on AWS `i8g.4xlarge` (AWS Graviton4 / Neoverse-V2, 16 physical cores, 128 GiB RAM, 96 GiB engine memory limit, AWS Nitro Gen3 local NVMe). Keeping the two hardware generations separated ensures every point on the live History chart is strictly apples-to-apples on identical hardware.
