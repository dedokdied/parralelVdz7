import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

public class SemaphoreWorkshopV3 {

    private static final class Waiter { // ожидающий
        final Thread thread;
        final int permitsNeeded;

        Waiter(Thread thread, int permitsNeeded) {
            this.thread = thread;
            this.permitsNeeded = permitsNeeded;
        }
    }

    public static class SimpleSemaphore {

        private int permits; // число разрешений
        // по сути - сколько мест свободно сейчас

        private final Queue<Waiter> queue = new ArrayDeque<>(); // очередь ожидающих, когда разрешений нет
        // вставать надо в конец очереди

        private final Object lock = new Object(); // обьект замка

        // создание
        public SimpleSemaphore(int startPermits) {
            if (startPermits < 0) { // если разрешений изначально меньше 0
                throw new IllegalArgumentException("разрешений не может быть меньше 0"); // ошибка с сообщением
            }
            this.permits = startPermits;
        }

        // занять одно место
        public void acquire() {
            acquire(1);
        }

        // занять несколько мест одному потоку
        public void acquire(int count) {
            if (count <= 0) {
                throw new IllegalArgumentException("количество должно быть больше 0");
            }

            // Мы запоминаем свой поток, работать будем с ним 
            Thread me = Thread.currentThread();

            // пробуем забрать
            Waiter waiter;
            boolean taken = false;
            // флажок, говорящий, что места забраны
            synchronized (lock) {
                // если очередь пустая
                if (permits >= count && queue.isEmpty()) { 
                    permits -= count;
                    taken = true;
                    waiter = null; // ждать не надо
                
                // Если очередь не пуста, то поток встает в очередь
                } else {
                    waiter = new Waiter(me, count);
                    queue.add(waiter);
                }
            }

           // если true - то я как поток работаю дальше
           // если false - то встаю в очередь 
            if (taken) {
                return;
            }


            // Ожидание, пока не хватит мест
            Waiter nextToWake = null;
            // кого разбудить после себя

            // цикл ожидания
            while (true) {

                // поток спит до unpark
                LockSupport.park();

                // проснулись
                synchronized (lock) {
                    //если хватает мест и мы первые в очереди
                    if (permits >= waiter.permitsNeeded && queue.peek() == waiter) {
                        // убираем себя из головы очереди
                        queue.poll();
                        // занимаем свои места
                        permits -= waiter.permitsNeeded;

                        // Если после потока остались еще свободные места
                        if (permits > 0) {
                            // запоминаем кого будить следующим 
                            nextToWake = queue.peek();
                        }
                        break;
                    }
                }
            }

            // если есть кто-то после нас
            if (nextToWake != null) {
                //будим его
                LockSupport.unpark(nextToWake.thread);
            }
        }

        // вернуть одно место
        public void release() {
            release(1);
        }

        // вернуть n мест
        public void release(int count) {
            if (count <= 0) {
                throw new IllegalArgumentException("количество должно быть больше 0");
            }

            // тут будет лежать первый поток в очереди
            Waiter next;

            // входим под замок
            synchronized (lock) {
                // возвращаем count мест
                permits += count;
                // смотрим первого в очереди
                next = queue.peek();
            }

            // если он есть, то будим
            if (next != null) {
                LockSupport.unpark(next.thread);
            }
        }

        // сколько свободно
        public int availablePermits() {
            synchronized (lock) {
                return permits; // возвращаем сколько сейчас разрешений
            }
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    // тестируем 
    private static void testLimit(int permits) throws Exception {
        final SimpleSemaphore semaphore = new SimpleSemaphore(permits); // семафор на permits разрешений
        final AtomicInteger inside = new AtomicInteger(0); // сколько внутри сейчас
        final AtomicInteger maxInside = new AtomicInteger(0); // максимум внутри одновременно

        int threadCount = permits * 3; // допустим потоков в 3 раза больше, чем есть мест
        List<Thread> threads = new ArrayList<>(); // список потоков

        for (int t = 0; t < threadCount; t++) { // создаем потоки
            Thread thread = new Thread(new Runnable() { // новый поток
                public void run() { // 
                    semaphore.acquire(); // заходим
                    try {
                        int current = inside.incrementAndGet(); // входим, увеличиваем счетчик потоков
                        if (current > maxInside.get()) { // если current это новый максимум, то задаем его
                            maxInside.set(current);
                        }

                        try {
                            Thread.sleep(20);
                            // поток засыпает, нужно для теста, чтобы мы смогли словить число единовременно находящихся внутри потоков
                        } catch (InterruptedException e) {
                            // если поток прервали
                            Thread.currentThread().interrupt();
                        }

                        // когда поток вышел, уменьшаем счестчик потоков внутри на 1
                        inside.decrementAndGet();
                    } finally {
                        // в любом случае
                        semaphore.release(); // отдаем разрешение обратно после выхода
                    }
                }
            });
            // запоминаем поток
            threads.add(thread);
            // запускаем поток
            thread.start();
        }

        // ждем все потоки
        for (Thread thread : threads) {
            thread.join(10000);
            check(!thread.isAlive(), "поток теста не завершился за 10 секунд");
        }
        // если какой-то из рабочих потоков завис, то ошибка

        check(maxInside.get() <= permits, "внутри было " + maxInside.get() + ", а разрешений " + permits);
        check(maxInside.get() >= 1, "никто не зашёл внутрь");
        check(semaphore.availablePermits() == permits, "все разрешения должны вернуться");

        System.out.println("OK: лимит " + permits + " соблюдён, maxInside = " + maxInside.get());
    }

    public static void main(String[] args) throws Exception {
        testLimit(3); 
        testLimit(5); 
    }
}
