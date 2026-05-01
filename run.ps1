# Script PowerShell pour lancer le projet Kafka

# Configuration
$KAFKA_HOME = "C:\kafka"  # À adapter selon votre installation
$BOOTSTRAP_SERVERS = "localhost:9092"

function Create-Topics {
    Write-Host "📌 Création des topics Kafka..." -ForegroundColor Cyan

    Write-Host "   → pos-events (4 partitions)" -ForegroundColor Gray
    & "$KAFKA_HOME\bin\windows\kafka-topics.bat" --create `
        --bootstrap-server $BOOTSTRAP_SERVERS `
        --topic pos-events `
        --partitions 4 `
        --replication-factor 1 `
        --if-not-exists

    Write-Host "   → alertes-retours (1 partition)" -ForegroundColor Gray
    & "$KAFKA_HOME\bin\windows\kafka-topics.bat" --create `
        --bootstrap-server $BOOTSTRAP_SERVERS `
        --topic alertes-retours `
        --partitions 1 `
        --replication-factor 1 `
        --if-not-exists

    Write-Host "✅ Topics créés!" -ForegroundColor Green
}

function Build-Project {
    Write-Host "🔨 Compilation du projet..." -ForegroundColor Cyan
    mvn clean compile -q
    if ($LASTEXITCODE -eq 0) {
        Write-Host "✅ Compilation réussie!" -ForegroundColor Green
    } else {
        Write-Host "❌ Erreur de compilation!" -ForegroundColor Red
        exit 1
    }
}

function Start-Simulateur {
    param(
        [string]$IdCaisse = $null
    )
    Write-Host "🚀 Démarrage du simulateur de caisse..." -ForegroundColor Cyan
    if ($IdCaisse) {
        mvn exec:java -Dexec.mainClass="tn.utm.kafka.SimulateurCaisse" -Dexec.args="$IdCaisse" -q
    } else {
        mvn exec:java -Dexec.mainClass="tn.utm.kafka.SimulateurCaisse" -q
    }
}

function Start-ChiffreAffaires {
    Write-Host "📊 Démarrage du consumer Chiffre d'Affaires..." -ForegroundColor Cyan
    mvn exec:java -Dexec.mainClass="tn.utm.kafka.ChiffreAffairesParVille" -q
}

function Start-DetecteurAnomalies {
    Write-Host "🚨 Démarrage du détecteur d'anomalies..." -ForegroundColor Cyan
    mvn exec:java -Dexec.mainClass="tn.utm.kafka.DetecteurAnomalies" -q
}

function Show-Topics {
    Write-Host "📋 Topics disponibles:" -ForegroundColor Cyan
    & "$KAFKA_HOME\bin\windows\kafka-topics.bat" `
        --list `
        --bootstrap-server $BOOTSTRAP_SERVERS
}

function Show-ConsumerGroups {
    Write-Host "👥 Groupes de consumers:" -ForegroundColor Cyan
    & "$KAFKA_HOME\bin\windows\kafka-consumer-groups.bat" `
        --list `
        --bootstrap-server $BOOTSTRAP_SERVERS
}

function Show-GroupLag {
    param([string]$Group = "ca-1")
    Write-Host "📊 LAG du groupe: $Group" -ForegroundColor Cyan
    & "$KAFKA_HOME\bin\windows\kafka-consumer-groups.bat" `
        --describe `
        --group $Group `
        --bootstrap-server $BOOTSTRAP_SERVERS
}

# Menu
if($args.Count -eq 0) {
    Write-Host "`n=== Mini-projet Kafka: Pipeline de logs temps réel ===" -ForegroundColor Yellow
    Write-Host "Commandes disponibles:" -ForegroundColor Yellow
    Write-Host "  .\run.ps1 setup           - Créer les topics"
    Write-Host "  .\run.ps1 build           - Compiler le projet"
    Write-Host "  .\run.ps1 sim [id]        - Démarrer 1 simulateur"
    Write-Host "  .\run.ps1 ca              - Démarrer le consumer (CA)"
    Write-Host "  .\run.ps1 alerte          - Démarrer le détecteur d'anomalies"
    Write-Host "  .\run.ps1 topics          - Lister les topics"
    Write-Host "  .\run.ps1 groups          - Lister les groupes"
    Write-Host "  .\run.ps1 lag [groupe]    - Afficher le LAG"
    Write-Host ""
} else {
    switch($args[0]) {
        "setup"   { Create-Topics }
        "build"   { Build-Project }
        "sim"     { Start-Simulateur $args[1] }
        "ca"      { Start-ChiffreAffaires }
        "alerte"  { Start-DetecteurAnomalies }
        "topics"  { Show-Topics }
        "groups"  { Show-ConsumerGroups }
        "lag"     { Show-GroupLag $args[1] }
        default   { Write-Host "❌ Commande inconnue: $($args[0])" -ForegroundColor Red }
    }
}

