#!/bin/bash -l
# Soak test on a SLURM cluster's CPU nodes (ROADMAP.md item 4): one daemon per node, the driver
# (tests/soak.py --slurm) on the first. Run from the folder the tarball was unpacked into:
#   sbatch -N 3 -p compute-short -t 00:50:00 tests/soak_slurm.sh 0.5    # smoke run: one fault cycle
#   sbatch -N 3 tests/soak_slurm.sh 72                                     # then the same with -N 5
# Output: soak_<job>.jsonl (every fault and check), soak_<job>.log, daemon_<job>_<k>.log.
#SBATCH --job-name=rfsa-soak
#SBATCH --partition=compute-long
#SBATCH --time=3-01:00:00
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=4
#SBATCH --mem=8G
#SBATCH --output=soak_%j.log
module load python/3.11.10 2>/dev/null && unset PYTHONHOME
PY=$(command -v python3.11 || command -v python3)  # the harness runs on 3.9 too
echo "rfsa-soak: $("$PY" --version) at $PY, nodes $SLURM_JOB_NODELIST"
exec "$PY" tests/soak.py --slurm --hours "${1:-72}" --rate 50 --daemon "$PWD/rfsa-daemon" --out "soak_$SLURM_JOB_ID.jsonl"
