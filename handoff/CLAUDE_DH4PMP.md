# CLAUDE_DH4PMP – instruktioner til dh4pmp CLI
Forklarer hvordan du interagerer med dh4pmp-CLI i en chat-session.

## LEVERINGSREGEL – læs dette først

**Claude leverer ALTID kode og specs som tarball — aldrig som løse filer i chatten.**

Undtagelser kun hvis Henrik eksplicit beder om det (fx "vis mig bare filen").

Tarball-struktur:
```
manifest.yaml          ← i roden, UDEN projektmappe foran
projekt-navn/fil1.py
projekt-navn/pipeline/dodo.py
```

## dh4pmp update – sådan laver du en patch-tarball
Pak altid med rodmappe – aldrig flade filer i roden:
```
projekt-navn/fil1.py
projekt-navn/pipeline/dodo.py
```
Undtagelse: `dh4pmp install --flat` – filnavne skal da være unikke.

manifest.yaml placeres i tarballens rod (ikke under rodmappen):
```yaml
project: mit-projekt
commit: "feat: kort præcis beskrivelse"
files:
  - src: update.py                        # filnavn i tarballen UDEN rodmappe
    dst: dh4pmp/cli/commands/update.py    # relativ til projekt-rod
  - src: dodo.py
    dst: dodo.py
```
- `src`: filnavn i tarballen **uden** rodmappe (`pipeline/dodo.py`, ikke `proj/pipeline/dodo.py`)
- `dst`: relativ til projekt-rod (der hvor `pyproject.toml` / `.git` ligger)
- `project`: normaliseres (dash↔underscore) ved sammenligning med cwd
- `commit`: kopieres til clipboard – skriv den færdig og præcist

## Kør altid fra projekt-rod
```bash
cd ~/Documents/dh4pmp-cli   # selvstændigt repo
dh4pmp update patch.tar.gz
```

## handoff/-struktur (auto-håndteret af dh4pmp update)
```
handoff/
├── log.md              ← i git
├── archives/           ← IKKE i git
├── manifests/          ← i git (audit trail)
└── claude_code/        ← i git — spec-filer til Claude Code-sessioner
```

## Claude Code-instruktioner i tarball
Når du skriver en spec til Claude Code, skal den med i tarball'en:
```
handoff/claude_code/<opgave-navn>.md
```

Eksempel i manifest.yaml:
```yaml
files:
  - src: diagrams-in-arxiv/handoff/claude_code/fetch_crossref_spec.md
    dst: handoff/claude_code/fetch_crossref_spec.md
```

Instruktionsfilen skal indeholde:
- Opgavens scope (præcis hvilke filer der oprettes/ændres)
- Input/output med kolonnenavne
- Constraints og kodestil-krav
- Hvad Claude Code *ikke* må gøre

**Regel: Claude skriver spec, ikke implementation.**
Tarballs til Claude Code indeholder kun spec-filer og evt. rettede eksisterende filer.
Claude skriver aldrig kodeudkast i chatten som forarbejde til Claude Code —
det skaber to versioner og spild af tokens.

## dh4pmp return – aflever Code's output til Claude
Kør efter en Claude Code-session når Code har kørt `git add`:
```bash
dh4pmp return        # pakker stagede filer + session_summary.yaml til zip
```

Zippen uploades manuelt i Claude. Commit-beskeden fra `session_summary.yaml`
kopieres automatisk til clipboard.

### session_summary.yaml
Code skal skrive `handoff/session_summary.yaml` (overskriv ved hvert run):
```yaml
summary: "Kort beskrivelse af hvad der blev gjort"
commit: "type: præcis beskrivelse"
notes: ""
```

## dh4pmp code – start Claude Code med en spec
Vælg spec fra `handoff/claude_code/`, render startprompt, kopiér til clipboard:
```bash
dh4pmp code          # vælg fra liste, prompt på clipboard
dh4pmp code --delete # slet spec-filen bagefter
```

Prompten indeholder spec-stien og instruerer Code om at skrive
`session_summary.yaml` når opgaven er færdig.