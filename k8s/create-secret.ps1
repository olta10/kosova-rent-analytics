# Krijon Secret-in e Kubernetes nga skedari .env (sekretet nuk ruhen kurrë në Git).
# Ekzekutimi nga rrënja e projektit:  powershell -ExecutionPolicy Bypass -File k8s\create-secret.ps1
$envVars = @{}
Get-Content .env | Where-Object { $_ -match '^\s*[A-Z_]+=' } | ForEach-Object {
    $k, $v = $_ -split '=', 2
    $envVars[$k.Trim()] = $v.Trim()
}
foreach ($key in 'JWT_SECRET', 'POSTGRES_PASSWORD', 'ADMIN_PASSWORD') {
    if (-not $envVars[$key]) { throw "Mungon $key te .env (ekzekuto: python -m rentks.cli setup-env)" }
}
$dbUrl = "postgresql+psycopg://rentks:$($envVars['POSTGRES_PASSWORD'])@postgres:5432/rentks"

kubectl -n rentks delete secret rentks-secrets --ignore-not-found
kubectl -n rentks create secret generic rentks-secrets `
    --from-literal=JWT_SECRET=$($envVars['JWT_SECRET']) `
    --from-literal=POSTGRES_PASSWORD=$($envVars['POSTGRES_PASSWORD']) `
    --from-literal=ADMIN_PASSWORD=$($envVars['ADMIN_PASSWORD']) `
    --from-literal=DATABASE_URL=$dbUrl
