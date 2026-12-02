import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

// Lanceur Windows : une seule fenetre pour tout demarrer (Docker, Kafka, services Java) et tout arreter.
// Utilisation : lancer.cmd   (ou lancer.cmd JETONS). Aucune compilation : java lit ce fichier directement.
public class Lanceur {

    static final Path LOGS = Path.of("logs");
    static final Path PIDS = LOGS.resolve("lanceur.pids");
    static final List<Process> services = new ArrayList<>();
    static final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    // sous Windows un port ferme met 2 s a refuser la connexion : pour savoir si un service repond, on n'attend que 0,5 s
    static final HttpClient rapide = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(500)).build();
    static boolean navigateurOuvert;

    public static void main(String[] args) throws Exception {
        if (!Files.exists(Path.of("docker-compose.yml"))) { System.out.println("Lancez ce programme avec lancer.cmd, dans le dossier du projet."); return; }
        Files.createDirectories(LOGS);
        Runtime.getRuntime().addShutdownHook(new Thread(Lanceur::arreterServices));   // fenetre fermee : tout s'arrete
        BufferedReader clavier = new BufferedReader(new InputStreamReader(System.in));
        String choix = args.length > 0 ? args[0] : null;
        while (true) {
            if (choix == null) {
                System.out.print("""

                        ===== DINER DES PHILOSOPHES =====
                          1. Philosophes gâtés          (partie 1)
                          2. Superviseur naïf           (partie 2)
                          3. Sans verrou                (partie 3.1)
                          4. Avec verrou                (partie 3.2)
                          5. Jetons, sans superviseur   (partie 3.3)
                          6. Calcul sur un graphe       (partie 5, un mode doit tourner)
                          0. Tout arrêter et quitter
                        Votre choix :\s""");
                choix = clavier.readLine();
                if (choix == null) choix = "0";
            }
            try {
                switch (choix.trim().toUpperCase()) {
                    case "1", "GATE" -> demarrer("GATE");
                    case "2", "SUPERVISE" -> demarrer("SUPERVISE");
                    case "3", "SANS_VERROU" -> demarrer("SANS_VERROU");
                    case "4", "AVEC_VERROU" -> demarrer("AVEC_VERROU");
                    case "5", "JETONS" -> demarrer("JETONS");
                    case "6", "GRAPHE" -> graphe();
                    case "0" -> {
                        arreterServices();
                        executer(60, "docker", "compose", "down");
                        System.out.println("Tout est arrêté.");
                        return;
                    }
                    default -> System.out.println("Choix inconnu : tapez un chiffre de 0 à 6.");
                }
            } catch (Exception e) {
                System.out.println("\nERREUR : " + e.getMessage() + "\nDétails dans le dossier logs. Corrigez puis choisissez de nouveau.");
            }
            choix = null;
        }
    }

    static void demarrer(String mode, String... options) throws Exception {
        arreterServices();
        preparerDocker();
        if (!Files.exists(jar("philosopher-service")) || !Files.exists(jar("eureka-server"))
                || !Files.exists(jar("monitor-service")) || !Files.exists(jar("supervisor-service"))) {
            System.out.println("Compilation du projet (une seule fois)...");
            if (executer(600, "cmd", "/c", "mvn", "-q", "-DskipTests", "package") != 0) throw new IllegalStateException("la compilation a échoué (mvn package)");
        }
        if (repond("http://localhost:8080/etat") || repond("http://localhost:8761")) {
            throw new IllegalStateException("des services tournent déjà (lancés ailleurs). Dans Git Bash : scripts/stop.sh");
        }
        // Tout demarre en parallele : Eureka pendant qu'on prepare Kafka, puis les autres services et les philosophes ensemble
        // (les philosophes reessaient tout seuls tant que le superviseur n'est pas enregistre dans Eureka)
        System.out.println("Démarrage (mode " + mode + ")...");
        lancer("eureka", "eureka-server");
        System.out.println("Démarrage de Kafka...");
        demarrerKafka();
        String topics = "/opt/kafka/bin/kafka-topics.sh";
        // on vide les anciens evenements pour que le tableau de bord reparte de zero ; cette commande sert aussi a attendre Kafka
        attendre("Kafka", 60, () -> {
            Process p = new ProcessBuilder("docker", "exec", "philo-kafka", topics, "--bootstrap-server", "localhost:9092", "--delete", "--topic", "philosophes-evenements")
                    .redirectErrorStream(true).start();
            String sortie = new String(p.getInputStream().readAllBytes());
            return p.waitFor() == 0 || sortie.contains("does not exist");
        });

        lancer("monitor", "monitor-service");
        lancer("supervisor", "supervisor-service");
        for (int i = 1; i <= 5; i++) {
            List<String> a = new ArrayList<>(List.of("--server.port=" + (9000 + i), "--philo.id=" + i, "--philo.mode=" + mode));
            a.addAll(Arrays.asList(options));
            lancer("philosophe-" + i, "philosopher-service", a.toArray(String[]::new));
        }
        attendre("le moniteur", 90, () -> repond("http://localhost:8080/etat"));
        // la page s'ouvre des que le moniteur repond : on voit les philosophes apparaitre et agir en direct
        if (!navigateurOuvert && !Boolean.getBoolean("sans.navigateur")) {
            executer(10, "cmd", "/c", "start", "", "http://localhost:8080");
            navigateurOuvert = true;
        }
        System.out.println("Page du tableau de bord : http://localhost:8080 (les philosophes vont apparaître en direct)");
        attendre("le superviseur", 90, () -> repond("http://localhost:8081/fourchettes"));
        attendre("les 5 philosophes", 150, () -> lire("http://localhost:8080/etat").split("\"id\":", -1).length > 5);
        System.out.println("\nPRÊT (" + mode + "). Tableau de bord : http://localhost:8080");
        if (mode.equals("AVEC_VERROU")) System.out.println("Ordre de service : http://localhost:8081/deux/ordre");
    }

    // Docker vient parfois de redemarrer et n'est pas tout a fait pret : on reessaie 3 fois, et on affiche le vrai message d'erreur
    static void demarrerKafka() throws Exception {
        // Le conteneur philo-kafka existe peut-etre deja, cree depuis un autre dossier du projet (zip telecharge, copie...) :
        // "docker compose up" echouerait avec "container name already in use". On reutilise alors celui qui existe.
        if (executer(60, "docker", "start", "philo-kafka") == 0) return;
        for (int essai = 1; ; essai++) {
            if (executer(600, "docker", "compose", "up", "-d", "kafka") == 0) return;
            String detail = Files.readString(LOGS.resolve("lanceur-commandes.log")).strip();
            if (essai == 3) throw new IllegalStateException("Kafka n'a pas démarré :\n" + detail);
            System.out.println("Kafka n'est pas encore prêt, nouvel essai dans 5 s...");
            Thread.sleep(5000);
        }
    }

    static void graphe() throws Exception {
        if (!repond("http://localhost:9001/actuator/health")) { System.out.println("Lancez d'abord un mode (par exemple 1)."); return; }
        System.out.println("\nDegrés (10 000 noeuds, 100 000 arêtes) :");
        System.out.println(lire("http://localhost:9001/master/degres?noeuds=10000&aretes=100000&taches=5"));
        System.out.println("\nAccessibilité de 1 vers 777 (2 000 noeuds, 4 000 arcs) :");
        System.out.println(lire("http://localhost:9001/master/accessible?noeuds=2000&aretes=4000&s=1&t=777"));
    }

    // Docker Desktop doit tourner : on l'ouvre au besoin et on attend son moteur
    static void preparerDocker() throws Exception {
        if (executer(30, "docker", "info") == 0) return;
        File application = new File(System.getenv("ProgramFiles"), "Docker\\Docker\\Docker Desktop.exe");
        if (!application.exists()) throw new IllegalStateException("Docker Desktop est introuvable : ouvrez-le à la main puis recommencez");
        System.out.println("Ouverture de Docker Desktop (jusqu'à 3 minutes)...");
        executer(10, "cmd", "/c", "start", "", application.getAbsolutePath());
        attendre("Docker", 180, () -> executer(30, "docker", "info") == 0);
    }

    static Path jar(String service) { return Path.of(service, "target", service + "-0.0.1-SNAPSHOT.jar"); }

    static void lancer(String nom, String service, String... args) throws Exception {
        List<String> commande = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-jar", jar(service).toString()));
        commande.addAll(Arrays.asList(args));
        Process p = new ProcessBuilder(commande).redirectErrorStream(true).redirectOutput(LOGS.resolve(nom + ".log").toFile()).start();
        services.add(p);
        Files.writeString(PIDS, String.join("\n", services.stream().map(s -> String.valueOf(s.pid())).toList()));
        System.out.println("  " + nom);
    }

    static synchronized void arreterServices() {
        List<ProcessHandle> aArreter = new ArrayList<>(services.stream().map(Process::toHandle).toList());
        // restes d'une fenetre precedente fermee brutalement : seulement s'il s'agit bien d'un processus Java
        try {
            if (Files.exists(PIDS)) {
                for (String pid : Files.readAllLines(PIDS)) {
                    ProcessHandle.of(Long.parseLong(pid.trim()))
                            .filter(p -> p.info().command().map(c -> c.toLowerCase().endsWith("java.exe")).orElse(false))
                            .ifPresent(aArreter::add);
                }
            }
        } catch (Exception ignore) { }
        if (aArreter.isEmpty()) { balayer(); return; }
        System.out.println("Arrêt des services en cours...");
        aArreter.forEach(ProcessHandle::destroy);
        for (ProcessHandle p : aArreter) {
            try { p.onExit().get(15, TimeUnit.SECONDS); } catch (Exception e) { p.destroyForcibly(); }
        }
        balayer();
        services.clear();
        try { Files.deleteIfExists(PIDS); } catch (Exception ignore) { }
    }

    // Services lances ailleurs (start.sh, autre fenetre, commande a la main) : on les reconnait a leur jar.
    // Java ne donne pas la ligne de commande des autres processus sous Windows, on passe par PowerShell.
    static void balayer() {
        try {
            executer(30, "powershell", "-NoProfile", "-Command",
                    "Get-CimInstance Win32_Process | Where-Object { $_.Name -eq 'java.exe' -and $_.CommandLine -match "
                    + "'(eureka-server|monitor-service|supervisor-service|philosopher-service)-0.0.1' } "
                    + "| ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }");
        } catch (Exception ignore) { }
    }

    static int executer(int secondes, String... commande) throws Exception {
        Process p = new ProcessBuilder(commande).redirectErrorStream(true)
                .redirectOutput(LOGS.resolve("lanceur-commandes.log").toFile()).start();
        if (!p.waitFor(secondes, TimeUnit.SECONDS)) { p.destroyForcibly(); return -1; }
        return p.exitValue();
    }

    interface Condition { boolean vraie() throws Exception; }

    static void attendre(String quoi, int secondes, Condition condition) throws Exception {
        long fin = System.currentTimeMillis() + secondes * 1000L;
        while (!condition.vraie()) {
            if (services.stream().anyMatch(p -> !p.isAlive())) throw new IllegalStateException("un service Java s'est arrêté pendant le démarrage");
            if (System.currentTimeMillis() > fin) throw new IllegalStateException("pas de réponse de " + quoi + " après " + secondes + " s");
            Thread.sleep(500);
        }
    }

    static String lire(String url) {
        try {
            HttpRequest r = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(100)).build();
            return http.send(r, HttpResponse.BodyHandlers.ofString()).body();
        } catch (Exception e) {
            return "";
        }
    }

    static boolean repond(String url) {
        try {
            HttpRequest r = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(3)).build();
            return rapide.send(r, HttpResponse.BodyHandlers.discarding()).statusCode() < 500;
        } catch (Exception e) {
            return false;
        }
    }
}
