# Recuperar Fintracker en el HP

La rama `infra/fintracker-homelab-compose` contiene los scripts. Ejecutá los comandos desde la raíz del repositorio. El HP usa Ubuntu, Docker Compose, Python 3.12 con boto3 y age. La ASUS usa WSL, age, SSH, Python de Windows y AWS CLI de Windows con acceso de lectura a S3. El perfil AWS del HP solo necesita la escritura existente en `homelab/*` para los backups.

## Qué se guarda

- A las 04:00 UTC y al cerrar o reemplazar archivos de posiciones manuales, systemd sube el volumen completo a `s3://fintracker-snapshots/homelab/backups/daily/<fecha-UTC>/`. Una ejecución pendiente se recupera al arrancar el HP. La primera copia exitosa de cada mes también se guarda en `monthly/`.
- Cada par contiene `settings.age` con la configuración permitida y `data.tar.gz.age` con todos los archivos de datos, incluidos CSV, Parquet, manuales, jobs, logs y un manifiesto SHA-256. Los datos se publican al final. Elegí un par completo. Si hay una valuación en curso o cambia el contenido durante la captura, el servicio vuelve a intentar a los cinco minutos.
- S3 conserva los prefijos diarios durante 30 días y mensuales durante 365. Las versiones anteriores caducan después de un día adicional. Las reglas en `scripts/homelab/lifecycle.json` ya están aplicadas. Si en el futuro hay otras reglas en el bucket, preservalas al actualizar la configuración.
- La identidad privada está en la ASUS en `~/.config/fintracker-backup/identity.age` (modo 600). Windows guarda una segunda copia en `Fintracker/homelab/identity-v1` y los secretos de aplicación en `Fintracker/homelab/runtime-v1`. Ambas dependen de la ASUS. Guardá también la identidad privada en un gestor seguro independiente para cubrir la pérdida simultánea de los dos equipos.
- La clave de acceso de AWS se reprovisiona por separado para el perfil `fintracker-homelab`. Los cambios de contraseña, JWT o Etherscan requieren actualizar la copia de Windows. El script rechaza sobrescribir entradas. Para rotar, guardá una versión nueva y anotá la fecha de vigencia.

## Descargar y restaurar desde WSL

Usá un destino SSH cuya huella ya verificaste. El script exige host conocido y autenticación sin interacción. La huella ED25519 actual del HP es `SHA256:wDPjezYiQJL2SJ9xT7LCVISX2qor7uY4McV5qx0tEbs`. En un HP reconstruido, verificá la nueva huella desde su consola. El usuario necesita `sudo -n docker`. Si falta la imagen en el HP, prepará primero la configuración descrita abajo y ejecutá allí `sudo -n FINTRACKER_HOMELAB_CONFIG="$HOME/.config/fintracker-homelab" docker compose --env-file /dev/null -f docker-compose.homelab.yml build backend`.

```bash
set -eo pipefail
umask 077
hp=chulien@100.117.92.31
aws_cli=("/mnt/c/Program Files/Amazon/AWSCLIV2/aws.exe" --profile default --region us-east-1)
base=s3://fintracker-snapshots/homelab/backups
work=$(mktemp -d)
identity="$HOME/.config/fintracker-backup/identity.age"
if ! test -s "$identity"; then
  identity="$work/identity.age"
  python.exe scripts/homelab/vault.py restore identity-v1 > "$identity"
fi
"${aws_cli[@]}" sts get-caller-identity --query Arn
"${aws_cli[@]}" s3 ls "$base/daily/"
# Elegí un directorio de la lista. Para una mensual usá monthly/FECHA.
read -r -p "Directorio (daily/FECHA) " pair
for file in settings.age data.tar.gz.age; do
  "${aws_cli[@]}" s3 cp "$base/${pair%/}/$file" - --only-show-errors > "$work/$file"
done
age -d -i "$identity" -o "$work/runtime.env" "$work/settings.age"
python.exe scripts/homelab/vault.py restore runtime-v1 >> "$work/runtime.env"
volume=$(FINTRACKER_IDENTITY="$identity" bash scripts/homelab/restore.sh "$work/data.tar.gz.age" "$hp")
echo "$volume"
```

El script descifra en WSL, transfiere por SSH y verifica todos los archivos contra el manifiesto en un volumen nuevo `fintracker-restore-<uuid>`. El contenedor se ejecuta sin red. Para comparar con el volumen original cuando sigue disponible y corresponde al mismo instante, ejecutá desde WSL lo siguiente. Un código de salida 0 indica igualdad.

```bash
ssh "$hp" "sudo -n docker run --rm --network none --read-only -v fintracker-homelab_data:/original:ro -v $volume:/copy:ro fintracker-homelab-backend diff -qr /original /copy"
```

## Reponer el servicio tras una pérdida

Solo en un HP de reemplazo o durante una recuperación planificada, prepará los archivos desde WSL. Los comandos requieren un destino sin configuración previa. El archivo `credentials` debe contener únicamente el perfil AWS de homelab, en formato de credenciales compartidas de AWS, con permisos 600. Provisionalo por un canal seguro en `~/.config/fintracker-homelab/credentials` del HP.

```bash
ssh "$hp" 'umask 077; set -C; mkdir -p ~/.config/fintracker-homelab && cat > ~/.config/fintracker-homelab/runtime.env' < "$work/runtime.env"
age-keygen -y "$identity" | ssh "$hp" 'sudo -n install -d /etc/fintracker-backup && sudo -n install -m644 /dev/stdin /etc/fintracker-backup/recipient'
```

En el HP, cargá el nombre del volumen verificado. La copia hacia el volumen canónico se detiene si ya contiene datos. Para conservar un volumen existente, recuperá en otro host. Ejecutá desde el checkout del homelab con permisos de lectura para los HTML de frontend.

```bash
set -e
read -r -p "Volumen verificado " volume
[[ "$volume" =~ ^fintracker-restore-[a-f0-9-]+$ ]]
sudo -n docker volume inspect "$volume" >/dev/null
sudo -n docker volume create fintracker-homelab_data
sudo -n docker run --rm --network none --read-only \
  -v "$volume:/source:ro" -v fintracker-homelab_data:/target \
  fintracker-homelab-backend sh -ec 'test -z "$(ls -A /target)" && test -s /source/job_runs/valuations/latest.json && cp -a /source/. /target/ && diff -qr /source /target'
sudo -n FINTRACKER_HOMELAB_CONFIG="$HOME/.config/fintracker-homelab" docker compose --env-file /dev/null -f docker-compose.homelab.yml up -d --build --wait
curl -fsS http://127.0.0.1:18080/api/health
sudo -n bash scripts/homelab/install-backup.sh
```

Revisá cartera, posiciones manuales y Jobs. El instalador realiza una primera copia y habilita el timer y el monitor de archivos de backup. Desde WSL, al terminar, eliminá los archivos temporales con `rm -rf -- "$work"`. Para borrar exclusivamente el volumen de ensayo ya verificado usá `ssh "$hp" "sudo -n docker volume rm $volume"` tras comprobar el nombre.

## Operación

En el HP, `systemctl list-timers fintracker-backup.timer`, `systemctl status fintracker-backup.path` y `sudo journalctl -u fintracker-backup.service -n 25` muestran el próximo horario, el monitor y los últimos resultados. Para forzar una copia usá `sudo systemctl start fintracker-backup.service`. La recuperación se puede ensayar sin detener la aplicación.

Para actualizar secretos tras una rotación, desde WSL con la misma variable `hp` y un nombre de versión nuevo, usá la siguiente tubería. Verificá que estén presentes las tres variables en el origen. Seleccioná la versión correspondiente al recuperar.

```bash
ssh "$hp" 'grep -E "^(DEMO_AUTH_PASSWORD|JWT_SECRET|ETHERSCAN_API_KEY)=" ~/.config/fintracker-homelab/runtime.env' | python.exe scripts/homelab/vault.py save runtime-v2
```
