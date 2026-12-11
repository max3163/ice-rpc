# ADR — Property-based testing avec `proptest`

Statut : accepté
Date : 2026-12-11

## Contexte

Avant cette décision, le workspace n'utilisait **aucune** bibliothèque de
property-based testing : ni `proptest`, ni `quickcheck`, ni `arbitrary`. Le
constat est vérifiable dans les sources, dans les manifests et dans
`Cargo.lock`, où aucun de ces crates n'apparaissait.

La stratégie de test existante est entièrement **déterministe** :

- tests unitaires par exemples choisis à la main (`#[cfg(test)] mod tests`) ;
- tests d'intégration scénarisés (`ice-rpc/tests/`) ;
- golden tests d'expansion de macros (`ice-rpc-macros`) ;
- compile-fail via `trybuild` (`ice-rpc-macros-tests`) ;
- une matrice de conformité écrite à la main pour les opérateurs
  (`ice-rpc-rx/src/transform/conformance.rs`) ;
- des benchmarks `criterion`.

Cette approche couvre bien les chemins nominaux, mais laisse de côté les
**propriétés universelles** (roundtrip, idempotence, lois algébriques,
absence de panique sur entrée arbitraire) que seuls des exemples ne peuvent
pas garantir.

## Contrainte : philosophie de dépendances

Le workspace minimise radicalement ses dépendances et documente chaque choix
(`env_logger` sans `regex`, `FxHasher` ré-implémenté plutôt que `rustc-hash`,
`deny.toml` avec liste blanche de licences et `multiple-versions = "warn"`).
Toute nouvelle dépendance doit donc :

1. rester **dev-only** (jamais dans un binaire livré) ;
2. ne pas polluer l'arbre de dépendances de production ;
3. respecter la liste blanche de licences.

## Options étudiées

| Option | Avantages | Inconvénients |
|---|---|---|
| **A. `proptest` dev-only** | Shrinking automatique, stratégies composables, `prop_assert!`, large écosystème | Arbre transitif le plus lourd (`rand`, `bit-set`, `bit-vec`, `regex-syntax`…) |
| **B. `quickcheck`** | Plus léger | Shrinking et expressivité moindres |
| **C. Générateurs maison** | Zéro dépendance, aligné sur la philosophie actuelle | Réinvente génération, shrinking et stratégies |

## Décision

Adopter l'**option A**, `proptest` **strictement dev-only**, avec deux
mitigations pour coller à la philosophie du projet :

- `default-features = false, features = ["std"]` : la feature `fork` est
  désactivée, ce qui retire `rusty-fork`, `tempfile` et `wait-timeout`. Les
  propriétés n'ont besoin que de générer et de réduire, pas d'un runner
  isolé par fork.
- déclaration **une seule fois** au niveau `[workspace.dependencies]`, puis
  référencée par `{ workspace = true }` dans les crates concernées, comme
  toutes les dépendances inter-crates du workspace.

L'ajout étant en `[dev-dependencies]`, le contrôle de pureté de la CI
(`cargo tree -e normal`) et les binaires livrés restent inchangés.

## Périmètre initial (pilotes)

Cinq propriétés à fort rendement :

1. **Hashers** (`ice-rpc/src/hash.rs`) : déterminisme, égalité forme
   entière / forme octets, absence de panique sur entrée arbitraire.
2. **`WireEvent`** (`ice-rpc/src/types/wire.rs`) : roundtrip rkyv et
   cohérence `Event` ↔ `WireEvent` / `normalize_wire_event`.
3. **`correlation_id`** (`ice-rpc/src/types/header.rs`) : roundtrip
   format → parse, forme pointillée et non pointillée.
4. **Opérateurs `ice-rpc-rx`** : lois algébriques (`map` fusionnable,
   `filter` composable, `merge` en multiensemble, un et un seul `Complete`
   terminal).
5. **Grammaire Phoenix** (`ice-rpc/src/channels_gateway/protocol.rs`) :
   `valid_ref`, `valid_topic` et parsing JSON des pushes.

## Impact mesuré sur l'arbre de dépendances

Avec `default-features = false, features = ["std"]`, `cargo tree -p proptest`
donne **12** crates transitifs, tous sous licence permissive déjà autorisée :

```text
proptest
├── bitflags, num-traits, unarray, regex-syntax
├── rand, rand_core, rand_xorshift, getrandom
└── chacha20, cpufeatures, core_detect, cfg-if
```

La feature `fork` est bien hors de l'arbre : ni `rusty-fork`, ni `tempfile`,
ni `wait-timeout`. `cargo deny check licenses bans` renvoie
`bans ok, licenses ok` (les avertissements `multiple-versions` observés — par
exemple `winnow` — sont préexistants et sans rapport avec `proptest`). Le
contrôle de pureté de la CI (`cargo tree -e normal`) ne voit rien de tout cela,
puisque `proptest` est `dev-only`.

## Shrinking et fichiers de régression

Quand une propriété échoue, `proptest` **réduit** automatiquement le cas
fautif à une entrée minimale et l'écrit dans un fichier `*.txt` sous un
répertoire `proptest-regressions/` voisin du module testé.
Ces fichiers doivent être **versionnés** : ils sont rejoués en premier à chaque
run, ce qui transforme un bug trouvé une fois en test de non-régression
permanent. Un fichier de régression ne se supprime que lorsque le bug qu'il
couvre est compris et corrigé.

## Conséquences

- Les tests de propriétés vivent dans un module `proptests` par site ciblé,
  à côté des tests par exemples, qui sont **conservés** : les deux se
  complètent (exemples = contrats nommés, propriétés = invariants généraux).
- Une tâche `cargo make proptest` et un pas de CI à nombre de cas réduit
  (`PROPTEST_CASES`) bornent le coût. En cas d'échec, `proptest` écrit un
  fichier de régression reproductible ; il est versionné et rejoué en
  priorité.
- Le nombre de cas par défaut reste celui de `proptest` en local ; la CI le
  réduit pour contenir le temps de build.
