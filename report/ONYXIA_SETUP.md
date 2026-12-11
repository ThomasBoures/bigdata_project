# Reprendre le projet sur Onyxia

## 1. Lancer le service

Portail Onyxia → *Catalogue de services* → **Vscode-pyspark**. Les ressources par défaut suffisent (limite
`2000m` CPU / `2000Mi` RAM, c'est ce que les scripts Spark attendent). Activer le rôle Kubernetes **admin** seulement
si on veut lancer des Jobs (`kubectl auth can-i create jobs`).

Si le service reste bloqué en *Pending* et n'apparaît pas dans *Mes services* (install Helm en échec, quota CPU pris),
il faut demander à l'admin un `helm uninstall <release> -n <namespace>`.

## 2. Cloner le dépôt (chaque membre, à chaque nouveau service)

```bash
cd /home/onyxia/work
git clone https://github.com/ThomasBoures/bigdata_project.git
cd bigdata_project
# Chaque membre utilise SON identité GitHub (contributions visibles exigées) :
git config user.name  "<pseudo GitHub>"
git config user.email "<id>+<pseudo>@users.noreply.github.com"   # adresse noreply : voir github.com/settings/emails
source src/setup/onyxia_init.sh
```

Authentification pour `git push` : renseigner une fois un token GitHub (fine-grained, accès *Contents: Read and write*
sur ce dépôt) dans *Mon compte → Git* du portail Onyxia. Il est injecté dans chaque nouveau service
(`GIT_PERSONAL_ACCESS_TOKEN`) et `onyxia_init.sh` configure git pour l'utiliser, sans l'écrire sur disque.
Le binôme doit être ajouté en collaborateur : *Settings → Collaborators* du dépôt.

## 3. Avant de fermer / supprimer le service

```bash
git add -A && git commit -m "..." && git push
aws s3 ls "s3://$BUCKET/project/" --recursive   # les données sont bien sur S3
```
