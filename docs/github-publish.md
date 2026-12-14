# Publish this source tree to GitHub

The target repository is:

https://github.com/mdaniyaldev2003-cpu/Secure-E-commerce-CDC-Lakehouse

1. Download the complete source ZIP and extract it.
2. Copy the contents of the ZIP's `secure-ecommerce-cdc-lakehouse` folder into your existing local folder `Desktop\Secure-Ecommerce-CDC-Lakehouse`, allowing source files to be replaced. Do not overwrite or delete `.env`, `.venv`, `data/olist/*.csv`, or Docker volumes.
3. Open PowerShell in the local project folder and run:

```powershell
.\scripts\publish_to_github.ps1
```

The publish script stages source files, blocks `.env`, Olist CSV/ZIP data, storage outputs and Python bytecode, commits, and pushes to `main`. It never force-pushes. If the remote already has a README/license initial commit and Git rejects the push, stop and resolve the history with a normal rebase; do not use `git push --force`.
