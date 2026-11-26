# Sharded replay of the order-selection prophet certificate

This workflow replays the numerical certificate for Bo Peng and Zhihao Gavin Tang's paper [*Order-selection Prophet Inequality (Almost) Goes I.I.D.*](https://arxiv.org/abs/2610.34892) (Theorem 6.1, Γ₁ = 0.74500001). It splits the work across many GitHub Actions jobs, combines the results, and applies the authors' own final checks.

## How it works

**The authors' package.** It is checked out at run time from [ahqspxy/order-selection-certificate](https://github.com/ahqspxy/order-selection-certificate), pinned to commit `5cc550c28b39`. This repository neither contains nor redistributes it.

**Each shard job:**
1. verifies the package against the authors' hash manifest;
2. builds their six interval-arithmetic engines with the runner's compiler;
3. evaluates its share of the 632,945 regions with their code.

A cost model balances the shares across jobs. It decides only which job evaluates which region; it never changes a result.

**The merge job:**
1. reruns the authors' manifest, kernel and cover-geometry checks;
2. confirms every region came back exactly once, with matching inputs and an endpoint below the certificate threshold;
3. counts how many endpoints match the stored ones bit for bit;
4. for a complete run, applies the authors' strict final inequality (`verify.assemble`) to the fresh endpoints.

## What a pass shows

A pass shows that the certificate reproduces on another operating system, CPU and compiler. It does not show that the engines implement the paper's mathematics correctly.

## Running it

```sh
gh workflow run certificate-replay -f shards=40 -f subset=all
gh run watch
gh run download --name merged
```

**Subsets** give cheaper partial runs:
- `tight:N`: the N regions with the largest stored bounds
- `kind:atlas`: one cover
- `method:refined_dp`: one engine

Partial runs end in `PASS_PARTIAL_SHARDED_REPLAY`.

## Running it locally

```sh
python3 -B harness/shard.py --package <checkout> --shard 0 --of 1 --subset tight:24 --out out/shard-0
python3 -B harness/merge.py --package <checkout> --shards-dir out --of 1 --subset tight:24 --out merged
```

## Safety

- The workflow starts only by manual trigger (`workflow_dispatch`), so only people with write access can run it.
- It runs with a read-only token, without stored credentials or secrets.
- Actions and the package are pinned to commit SHAs.
