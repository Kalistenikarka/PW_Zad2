import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;


record Hero(long id, String nick) {}
record Force(String type, double value) {}
record Weapon(String name, double skillAbility) {}
record GameSetup(Hero hero, Force force, Weapon weapon) {}
record Measurement<T>(T result, long elapsedNanos) {}

interface InterruptibleSupplier<T> {
    T get() throws InterruptedException;
}


class GamePreparationException extends RuntimeException {
    GamePreparationException(String message) {
        super(message);
    }

    GamePreparationException(String message, Throwable cause) {
        super(message, cause);
    }
}


class GameService {

    private volatile long wynikObliczen;


    Hero getHero(long heroId) {
        delay(200);
        return new Hero(heroId, "Luke");
    }

    void broadcastInvitations(Hero hero) {
        delay(450);
    }

    Force fetchForceFromApi(Hero hero) {
        delay(300);
        return new Force("JavaPower", 100.0);
    }

    void extensiveBattlePreparing() { // prawdziwe liczenie ok. 600 ms
        long koniec = System.nanoTime() + 600_000_000L;
        long x = 1;
        while (System.nanoTime() < koniec) {
            x = x * 31 + 7;
        }
        wynikObliczen = x;
    }

    Weapon prepareHeroForNextBattle(Hero hero, Force force) {
        delay(200);
        return new Weapon("Lightsaber", force.value() / 2);
    }

    void delay(int ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }


    private GamePreparationException opakuj(ExecutionException e) {
        Throwable przyczyna = e.getCause();
        if (przyczyna instanceof GamePreparationException g) {
            return g; // już nasz błąd - nie opakowujemy drugi raz
        }
        return new GamePreparationException("Przygotowanie rozgrywki sie nie udalo", przyczyna);
    }


    GameSetup prepareNewGame(long heroId) throws InterruptedException {
        if (heroId <= 0) {
            throw new IllegalArgumentException("heroId musi być większe od 0");
        }
        extensiveBattlePreparing();
        Hero hero = getHero(heroId);
        broadcastInvitations(hero);
        Force force = fetchForceFromApi(hero);
        Weapon weapon = prepareHeroForNextBattle(hero, force);
        return new GameSetup(hero, force, weapon);
    }


    GameSetup prepareNewGameConcurrent(long heroId) throws InterruptedException {
        if (heroId <= 0) {
            throw new IllegalArgumentException("heroId musi być większe od 0");
        }
        AtomicReference<Hero> heroRef = new AtomicReference<>();
        AtomicReference<Force> forceRef = new AtomicReference<>();
        AtomicReference<Weapon> weaponRef = new AtomicReference<>();
        AtomicBoolean op2Ok = new AtomicBoolean(false);
        AtomicBoolean op4Ok = new AtomicBoolean(false);

        Thread t4 = Thread.ofPlatform().name("op4").start(() -> {
            extensiveBattlePreparing();
            op4Ok.set(true);
        });
        Thread t1 = Thread.ofVirtual().name("op1").start(() -> heroRef.set(getHero(heroId)));
        t1.join();
        Hero hero = heroRef.get();
        if (hero == null) {
            t4.join();
            throw new GamePreparationException("Operacja 1 nie zwrocila bohatera");
        }
        Thread t2 = Thread.ofVirtual().name("op2").start(() -> {
            broadcastInvitations(hero);
            op2Ok.set(true);
        });
        Thread t3 = Thread.ofVirtual().name("op3").start(() -> forceRef.set(fetchForceFromApi(hero)));
        t3.join();
        Force force = forceRef.get();
        if (force == null) {
            t2.join();
            t4.join();
            throw new GamePreparationException("Operacja 3 nie zwrocila danych o sile");
        }
        Thread t5 = Thread.ofVirtual().name("op5")
                .start(() -> weaponRef.set(prepareHeroForNextBattle(hero, force)));
        t2.join();
        t4.join();
        t5.join();
        if (weaponRef.get() == null || !op2Ok.get() || !op4Ok.get()) {
            throw new GamePreparationException("Coś poszło nie tak");
        }
        return new GameSetup(hero, force, weaponRef.get());
    }

    GameSetup prepareNewGameExecutor(long heroId) throws InterruptedException {
        if (heroId <= 0) {
            throw new IllegalArgumentException("heroId musi być większe od 0");
        }
        try (ExecutorService pula = Executors.newFixedThreadPool(3,
                Thread.ofPlatform().name("game-pool-", 0).factory())) {

            Future<?> f4 = pula.submit(this::extensiveBattlePreparing);   // Runnable
            Future<Hero> f1 = pula.submit(() -> getHero(heroId));          // Callable
            Hero hero = f1.get();                                          // czekamy na bohatera

            Future<?> f2 = pula.submit(() -> broadcastInvitations(hero));
            Future<Force> f3 = pula.submit(() -> fetchForceFromApi(hero));
            Force force = f3.get();                                        // op. 5 nie czeka na op. 2

            Future<Weapon> f5 = pula.submit(() -> prepareHeroForNextBattle(hero, force));
            f2.get();
            f4.get();
            Weapon weapon = f5.get();
            return new GameSetup(hero, force, weapon);
        } catch (ExecutionException e) {
            throw opakuj(e);
        }
    }

    GameSetup prepareNewGameCompletableFuture(long heroId) throws InterruptedException {
        if (heroId <= 0) {
            throw new IllegalArgumentException("heroId musi być większe od 0");
        }
        try (ExecutorService io = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("io-", 0).factory());
             ExecutorService cpu = Executors.newFixedThreadPool(1,
                     Thread.ofPlatform().name("cpu-", 0).factory())) {

            CompletableFuture<Void> f4 = CompletableFuture.runAsync(this::extensiveBattlePreparing, cpu);
            CompletableFuture<Hero> f1 = CompletableFuture.supplyAsync(() -> getHero(heroId), io);
            CompletableFuture<Void> f2 = f1.thenAcceptAsync(this::broadcastInvitations, io);
            CompletableFuture<Force> f3 = f1.thenApplyAsync(this::fetchForceFromApi, io);

            CompletableFuture<Weapon> f5 = f1.thenCombineAsync(f3, this::prepareHeroForNextBattle, io);

            CompletableFuture<GameSetup> wynik = CompletableFuture.allOf(f2, f4, f5)
                    .thenApply(v -> new GameSetup(f1.join(), f3.join(), f5.join()));

            return wynik.get();
        } catch (ExecutionException e) {
            throw opakuj(e);
        }
    }
}

public class Main {

    static <T> Measurement<T> measure(InterruptibleSupplier<T> supplier) throws InterruptedException {
        long start = System.nanoTime();
        T wynik = supplier.get();
        return new Measurement<>(wynik, System.nanoTime() - start);
    }

    static long mediana(List<Long> lista) {
        List<Long> kopia = new ArrayList<>(lista);
        Collections.sort(kopia);
        int n = kopia.size();
        return (kopia.get((n - 1) / 2) + kopia.get(n / 2)) / 2;
    }

    public static void main(String[] args) throws InterruptedException {
        GameService s = new GameService();
        String[] nazwy = {"Sekwencyjny", "Watki (lab 1)", "ExecutorService", "CompletableFuture"};
        System.out.println("Start - to potrwa ok. 1 minute, prosze czekac...");

        // Rozgrzewka: 3 razy wszystkie warianty (wyniki wyrzucamy)
        for (int i = 0; i < 3; i++) {
            System.out.println("Rozgrzewka " + (i + 1) + "/3");
            measure(() -> s.prepareNewGame(1));
            measure(() -> s.prepareNewGameConcurrent(1));
            measure(() -> s.prepareNewGameExecutor(1));
            measure(() -> s.prepareNewGameCompletableFuture(1));
        }

        List<List<Long>> czasy = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            czasy.add(new ArrayList<>());
        }
        for (int i = 0; i < 10; i++) {
            czasy.get(0).add(measure(() -> s.prepareNewGame(1)).elapsedNanos() / 1_000_000);
            czasy.get(1).add(measure(() -> s.prepareNewGameConcurrent(1)).elapsedNanos() / 1_000_000);
            czasy.get(2).add(measure(() -> s.prepareNewGameExecutor(1)).elapsedNanos() / 1_000_000);
            czasy.get(3).add(measure(() -> s.prepareNewGameCompletableFuture(1)).elapsedNanos() / 1_000_000);
            System.out.println("Proba " + (i + 1) + "/10 gotowa");
        }

        long medSeq = mediana(czasy.get(0));
        System.out.println();
        System.out.printf("%-20s %-12s %s%n", "Wariant", "Mediana[ms]", "Przyspieszenie");
        for (int i = 0; i < 4; i++) {
            long med = mediana(czasy.get(i));
            System.out.printf("%-20s %-12d %.2f%n", nazwy[i], med, (double) medSeq / med);
        }
    }
}