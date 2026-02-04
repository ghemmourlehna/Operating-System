#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <fcntl.h>
#include <mqueue.h> // POSIX pour les sémaphores/mmap (sem_t)
#include <sys/ipc.h> // System V pour les files de messages
#include <sys/msg.h> // System V pour les files de messages
#include <sys/shm.h>
#include <semaphore.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <time.h>
#include <errno.h>

/* =============================
    CONSTANTES GLOBALES IMPOSEES
   ============================*/

#define N   5   // taille du tampon circulaire (nombre de cases)
#define M1  2   // Nombre de malades critiques attendus
#define M2  2   // Nombre de malades non critiques attendus
#define N1  3   // Nombre de types d'organes critiques
#define N2  3   // Nombre de types d'organes non critiques

// Clés pour les files de messages System V (valeurs arbitraires pour l'exemple)
#define KEY_QCR  1234
#define KEY_QNCR 1235
#define KEY_QIMP 1236

/* ==== Structures des messages (IPC System V) ==== */

/*
 * NOTE IMPORTANTE : pour System V (msgsnd/msgrcv), la structure envoyée doit
 * commencer par un champ ``long mtype``. msgrcv filtre ensuite sur ce mtype.
 * Les tailles passées à msgsnd/msgrcv doivent être la taille du payload sans
 * inclure sizeof(long), c'est pour cela que le code calcule "size_cr/size_imp".
 */

typedef struct {
    long mtype; // Type de message (requis pour System V)
    int num_malade;
    int num_organe;
} msg_simple_cr; // utilisé pour Qcr et Qncr (requêtes des malades)

typedef msg_simple_cr msg_simple_ncr; // même format pour non-critique

/*
 * msg_impl est la structure d'implantation / réponse que Chirurgien/Donneur
 * utilisent pour communiquer (via tube + tampon + Qimp).
 */
typedef struct {
    long mtype;       // Type de message (requis pour System V) -> réutilisé pour réponse
    int type_malade;  // 1=critique, 2=non critique (utilisé localement)
    int num_malade;   // index du malade
    int num_organe;   // type d'organe
} msg_impl;

/*
 * Tampon en mémoire partagée : un tableau circulaire de msg_impl, avec
 * des compteurs in/out et un compteur cpt (nombre d'éléments présents).
 * Ce tampon est protégé par les sémaphores 'nvide' et 'mutex'.
 */
typedef struct {
    msg_impl T[N];  // tampon circulaire
    int cpt;        // nb d'éléments présents
    int in;         // indice d'écriture
    int out;        // indice de lecture
} shm_t;

/* =============================
      GLOBAL VARIABLES 
   ============================*/

sem_t nvide;    /* nombre de cases vides dans tampon (sémaphore comptable) */
sem_t mutex;    /* exclusion mutuelle sur tampon (mutex binaire) */

// Les identifiants de files System V sont des int retournés par msgget
int Qcr;      /* file des malades critiques (ID System V) */
int Qncr;     /* file des malades non critiques (ID System V) */
int Qimp;     /* file d'implantation (ID System V) */

shm_t *shm;                 // pointeur vers la mémoire partagée (mmap)
int fd_tube;                /* descripteur du tube (FIFO) Chirurgien <-> Donneur */

/* =============================
    CREATION & INITIALISATION semaphore
   ============================*/

void Creer_et_initialiser_semaphores(void)
{
    // sem_init(&nvide, 1, N) : 1 => partagé entre processus (process-shared)
    if (sem_init(&nvide, 1, N) == -1) {
        perror("sem_init nvide");
        exit(EXIT_FAILURE);
    }
    // mutex initialisé à 1 (libre)
    if (sem_init(&mutex, 1, 1) == -1) {
        perror("sem_init mutex");
        exit(EXIT_FAILURE);
    }
}

/* =============================
    CREATION & INITIALISATION file message 
   ============================*/

void Creer_files_messages(void)
{
    int old;

    /* ------------------ Qcr ------------------ */
    old = msgget(KEY_QCR, 0666);       // Essayer d’ouvrir sans créer
    if (old != -1) {
        msgctl(old, IPC_RMID, NULL);   // Supprimer si elle existe
    }

    Qcr = msgget(KEY_QCR, IPC_CREAT | 0666);
    if (Qcr == -1) {
        perror("msgget Qcr");
        exit(EXIT_FAILURE);
    }

    /* ------------------ Qncr ------------------ */
    old = msgget(KEY_QNCR, 0666);
    if (old != -1) {
        msgctl(old, IPC_RMID, NULL);
    }

    Qncr = msgget(KEY_QNCR, IPC_CREAT | 0666);
    if (Qncr == -1) {
        perror("msgget Qncr");
        exit(EXIT_FAILURE);
    }

    /* ------------------ Qimp ------------------ */
    old = msgget(KEY_QIMP, 0666);
    if (old != -1) {
        msgctl(old, IPC_RMID, NULL);
    }

    Qimp = msgget(KEY_QIMP, IPC_CREAT | 0666);
    if (Qimp == -1) {
        perror("msgget Qimp");
        exit(EXIT_FAILURE);
    }
}
/* =============================
    CREATION & ATTACHEMENT tampon (mmap)
   ============================*/

void Creer_et_attacher_tampon(shm_t **pshm)
{
    // On utilise mmap MAP_ANONYMOUS | MAP_SHARED pour partager entre fork
    void *addr = mmap(NULL, sizeof(shm_t),
                      PROT_READ | PROT_WRITE,
                      MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (addr == MAP_FAILED) {
        perror("mmap shm");
        exit(EXIT_FAILURE);
    }
    *pshm = (shm_t *)addr;
    // initialisation des compteurs du tampon
    (*pshm)->cpt = 0;
    (*pshm)->in  = 0;
    (*pshm)->out = 0;
}

/* =============================
    CREATION tube (FIFO)
   ============================*/

void Creer_tube(int *tube)
{
    const char *fifo_path = "/tmp/tube_chir_donneur";

    // suppression si existe (safe) puis creation
    unlink(fifo_path);
    if (mkfifo(fifo_path, 0666) == -1 && errno != EEXIST) {
        perror("mkfifo");
        exit(EXIT_FAILURE);
    }

    // On ouvre en O_RDWR | O_NONBLOCK pour eviter blocage si seul un cote est ouvert
    int fd = open(fifo_path, O_RDWR | O_NONBLOCK);
    if (fd == -1) {
        perror("open fifo");
        exit(EXIT_FAILURE);
    }

    *tube = fd; // stocke le descripteur globalement
}

/* =============================
    PROCESSUS MALADES CRITIQUES
       ============================*/

/*
 * Implémentation d'une petite liste chaînée locale pour mémoriser
 * les requêtes qu'un malade critique a envoyées (utile pour vérifier
 * et supprimer la commande quand l'implantation réussit).
 */
typedef struct cellule {
    int num_malade;
    int num_organe;
    struct cellule *suiv;
} cellule_t;

static cellule_t *liste = NULL; // liste globale aux malades critiques (dans ce processus)

static int Agenerer(void) { return rand() % 2; } // décide aléatoirement d'envoyer une requête

static void enregistrer(cellule_t **pl, msg_simple_cr m) {
    cellule_t *p = malloc(sizeof(cellule_t));
    p->num_malade = m.num_malade;
    p->num_organe = m.num_organe;
    p->suiv = *pl; // insertion en tête
    *pl = p;
}

static void Supprimer(cellule_t **pl, msg_impl m) {
    // supprime la cellule correspondant au malade+organe
    cellule_t *p = *pl, *prec = NULL;
    while (p != NULL) {
        if (p->num_malade == m.num_malade && p->num_organe == m.num_organe) {
            if (prec == NULL) *pl = p->suiv;
            else prec->suiv = p->suiv;
            free(p);
            return;
        }
        prec = p;
        p = p->suiv;
    }
}

/*
 * MaladeCr : boucle principale d'un processus "malade critique".
 * - Envoie jusqu'à M1 requêtes critiques (aléatoirement) sur Qcr (msgsnd)
 * - Attend des réponses sur Qimp (msgrcv en mode IPC_NOWAIT filtrant mtype=1)
 * - Utilise une liste locale pour garder la trace des requêtes envoyées
 *   afin de supprimer la commande lorsqu'une implantation est reçue.
 */
void MaladeCr(void)
{
    msg_simple_cr mess1;
    msg_impl mess2;
    int i = 0, // i = nb requêtes envoyées
    nb_rep = 0; //  nb_rep = nb réceptions confirmées
    ssize_t n;

    // Taille du payload (sans sizeof(long mtype)) pour msgsnd/msgrcv System V
    const size_t size_cr = sizeof(msg_simple_cr) - sizeof(long);
    const size_t size_imp = sizeof(msg_impl) - sizeof(long);

    srand(getpid() ^ time(NULL)); // initialisation du rand pour ce processus

   do {
        // Envoi aléatoire de requêtes si on n'a pas atteint M1
        if (i < M1 && Agenerer()) {
            i++;
            int j = (rand() % N1) + 1; // choisir un organe critique entre 1..N1

            mess1.mtype = 1; // choix du mtype = 1 pour critique
            mess1.num_malade = i;
            mess1.num_organe = j;

            // msgsnd vers Qcr (file des requêtes critiques)
            if (msgsnd(Qcr, &mess1, size_cr, 0) == 0) {
                 printf("[MaladeCr] ENVOI requête (mtype 1) : malade=%d organe=%d\n",
                         mess1.num_malade, mess1.num_organe);
                 enregistrer(&liste, mess1); // mémorise la requête
            } else {
                 // En cas d'erreur, on l'ignore volontairement pour poursuivre
                 // perror("msgsnd Qcr MaladeCr");
            }
            fflush(stdout);
        }

        // Lecture non bloquante des réponses destinées aux malades critiques (mtype=1)
        n = msgrcv(Qimp, &mess2, size_imp, 1, IPC_NOWAIT);

        // Si on a bien lu un message complet (n == size_imp) => implantation réussie
        if (n != -1 && n == size_imp) {
             printf("[MALADE_CRITIQUE] Malade_%d: Implantation réussie de l'organe %d\n",
                    mess2.num_malade, mess2.num_organe);

             Supprimer(&liste, mess2); // supprime la commande correspondante
             nb_rep++;
             printf("[MaladeCr] RECEPTION organe : type=%d malade=%d organe=%d (nb_rep=%d/%d)\n",
                     mess2.type_malade, mess2.num_malade, mess2.num_organe, nb_rep, M1);
        }

        fflush(stdout);
        usleep(10000); // pause 10ms pour éviter boucle CPU-busy
    } while (nb_rep < M1); // boucle jusqu'à avoir reçu M1 implantations

    printf("[MaladeCr] TOUS les %d malades critiques ont reçu leur organe.\n", M1);
    fflush(stdout);
    exit(0); // fin du processus malade critique
}

/* =============================
    PROCESSUS MALADES NON CRITIQUES
   ============================*/

/*
 * Même logique que pour MaladeCr mais pour les malades non-critiques.
 * Différences : utilise Qncr (mtype=2) et liste_nc locale.
 */

typedef struct cellule_nc {
    int num_malade;
    int num_organe;
    struct cellule_nc *suiv;
} cellule_nc_t;

static cellule_nc_t *liste_nc = NULL;

static int Agenerer_nc(void) { return rand() % 2; }

static void enregistrer_nc(cellule_nc_t **pl, msg_simple_ncr m) {
    cellule_nc_t *p = malloc(sizeof(cellule_nc_t));
    p->num_malade = m.num_malade;
    p->num_organe = m.num_organe;
    p->suiv = *pl;
    *pl = p;
}

static void Supprimer_nc(cellule_nc_t **pl, msg_impl m) {
    cellule_nc_t *p = *pl, *prec = NULL;
    while (p != NULL) {
        if (p->num_malade == m.num_malade && p->num_organe == m.num_organe) {
            if (prec == NULL) *pl = p->suiv;
            else prec->suiv = p->suiv;
            free(p);
            return;
        }
        prec = p;
        p = p->suiv;
    }
}

void MaladeNCr(void)
{
    msg_simple_ncr mess1;
    msg_impl mess2;
    int i = 0, nb_rep = 0;
    ssize_t n;

    const size_t size_ncr = sizeof(msg_simple_ncr) - sizeof(long);
    const size_t size_imp = sizeof(msg_impl) - sizeof(long);

    srand(getpid() ^ time(NULL));

   do {
        if (i < M2 && Agenerer_nc()) {
            i++;
            int j = (rand() % N2) + 1; // organe non-critique

            mess1.mtype = 2; // mtype 2 => non critique
            mess1.num_malade = i;
            mess1.num_organe = j;

            //msg envoyer avec succée 
            if (msgsnd(Qncr, &mess1, size_ncr, 0) == 0) {
                 printf("[MaladeNCr] ENVOI requête (mtype 2) : malade=%d organe=%d\n",
                         mess1.num_malade, mess1.num_organe);
                 enregistrer_nc(&liste_nc, mess1);
            } else {
                // perror("msgsnd Qncr MaladeNCr");
            }
            fflush(stdout);
        }

        n = msgrcv(Qimp, &mess2, size_imp, 2, IPC_NOWAIT);

        if (n != -1 && n == size_imp) {
             printf("[MALADE_NON_CRITIQUE] Malade_%d: Implantation réussie de l'organe %d\n",
                    mess2.num_malade, mess2.num_organe);

             Supprimer_nc(&liste_nc, mess2);
             nb_rep++;
             printf("[MaladeNCr] RECEPTION organe : type=%d malade=%d organe=%d (nb_rep=%d/%d)\n",
                     mess2.type_malade, mess2.num_malade, mess2.num_organe, nb_rep, M2);
        }

        fflush(stdout);
        usleep(10000); // 10ms
    } while (nb_rep < M2);

    printf("[MaladeNCr] TOUS les %d malades non critiques ont reçu leur organe.\n", M2);
    fflush(stdout);
    exit(0);
}

/* =============================
    PROCESSUS CHIRURGIEN
   ============================*/

/*
 * Prelever : lit l'élément en position shm->out dans le tampon circulaire
 * et avance l'index out.
 * NOTE : cette fonction ne fait pas de vérification de borne; on suppose
 * qu'il y a déjà un élément (appelant doit s'assurer via semaphores).
 */
static void Prelever(msg_impl *mess2)
{
    int k = shm->out;
    *mess2 = shm->T[k];
    shm->out = (shm->out + 1) % N;
}

/*
 * Chirurgien :
 * - lit les requêtes Qcr (critique) et Qncr (non-critique) en mode non-bloquant
 * - pour chaque requête reçue, écrit un message dans le tube (FIFO) vers Donneur
 * - lit le tampon partagé (protégé par semaphores) pour prélever un organe
 * - envoie la réponse aux malades via Qimp (avec mtype = type_malade)
 */
void Chirurgien(void)
{
    msg_simple_cr mess1;      // pour lire Qcr/Qncr (payload)
    msg_impl mess2;           // message d'implantation à envoyer au donneur
    int i1 = 0;               // nb requêtes critiques reçues
    int i2 = 0;               // nb requêtes non critiques reçues
    int nb_rep = 0;           // nb implantations envoyées aux malades (réponses)
    ssize_t n;

    const size_t size_cr = sizeof(msg_simple_cr) - sizeof(long);
    const size_t size_imp = sizeof(msg_impl) - sizeof(long);

    do {
        /* Lecture de Qcr s'il reste des requêtes critiques attendues */
        if (i1 < M1) {
            // msgrcv avec mtype=0 lit le premier message disponible (quel que soit mtype)
            n = msgrcv(Qcr, &mess1, size_cr, 0, IPC_NOWAIT);
            if (n != -1) {
                i1 = i1 + 1;
                mess2.type_malade = 1; 
                mess2.num_malade  = mess1.num_malade;
                mess2.num_organe  = mess1.num_organe;
                // Envoi au donneur via tube (FIFO)
                write(fd_tube, &mess2, sizeof(mess2));

                printf("[Chirurgien] REQUETE CRITIQUE (msgrcv Qcr) recue : malade=%d organe=%d (i1=%d/%d)\n",
                       mess1.num_malade, mess1.num_organe, i1, M1);
                       fflush(stdout);
            }
        }

        /* Lecture de Qncr s'il reste des requêtes non critiques attendues */
        if (i2 < M2) {
            n = msgrcv(Qncr, &mess1, size_cr, 0, IPC_NOWAIT);
            if (n != -1) {
                i2 = i2 + 1;
                mess2.type_malade = 2; 
                mess2.num_malade  = mess1.num_malade;
                mess2.num_organe  = mess1.num_organe;
                write(fd_tube, &mess2, sizeof(mess2));

                printf("[Chirurgien] REQUETE NON CRITIQUE (msgrcv Qncr) recue : malade=%d organe=%d (i2=%d/%d)\n",
                       mess1.num_malade, mess1.num_organe, i2, M2);
                       fflush(stdout);
            }
        }

        /* Accès au tampon partagé : on verrouille mutex avant lecture de cpt */
        sem_wait(&mutex);

        if  (shm->cpt != 0) {
            sem_post(&mutex);                      // on libère rapidement le mutex

            // Il y a un élément : on prélève (sans autre vérification ici)
            Prelever(&mess2);
            printf("[Chirurgien] ORGANE recu du donneur : type=%d malade=%d organe=%d (cpt_avant=%d)\n",
                   mess2.type_malade, mess2.num_malade, mess2.num_organe, shm->cpt);
                       fflush(stdout);

            sem_wait(&mutex);                      // on verrouille pour modifier cpt
            shm->cpt = shm->cpt - 1;               // décrémente le compteur d'éléments
            sem_post(&mutex);                      // libère mutex
            sem_post(&nvide);                      // signale une case vide disponible

            // Prépare le champ mtype pour la réponse afin que le malade filtre par type
            mess2.mtype = mess2.type_malade; 
            // Envoi de la réponse sur Qimp (System V)
            msgsnd(Qimp, &mess2, size_imp, 0);  
            nb_rep = nb_rep + 1;

            printf("[Chirurgien] IMPLANTATION envoyee : mtype=%ld malade=%d organe=%d (nb_rep=%d/%d)\n",
                   mess2.mtype, mess2.num_malade, mess2.num_organe,
                   nb_rep, M1 + M2);
                       fflush(stdout);
        } else {
            sem_post(&mutex);                      // pas d'élément, on libère mutex
        }
        
        usleep(10000); // pause pour éviter boucle trop serrée
    } while (nb_rep != M1 + M2);                   // boucle jusqu'à traiter toutes les commandes

    printf("[Chirurgien] TOUTES les %d requetes (M1+M2) ont ete traitees.\n", M1 + M2);
    fflush(stdout);
    exit(0);
}

/* =============================
    PROCESSUS DONNEUR
   ============================*/

/*
 * Le donneur :
 * - lit les commandes envoyées par le chirurgien via le tube (FIFO)
 * - enregistre ces commandes dans des tableaux (Tcr et Tncr)
 * - génère aléatoirement des organes et, en cas de correspondance, dépose
 *   l'organe dans le tampon partagé (en respectant semaphores)
  */

typedef struct {
    int valide;       // 1 si une commande est présente
    int num_organe;   // type d'organe demandé
} cellule_tab_t;

static cellule_tab_t Tcr[M1 + 1]; // indexation par numero de malade (1..M1)
static cellule_tab_t Tncr[M2 + 1];

static void enregistrer_cmd(msg_impl mess2)
{
    // On marque la commande comme valide et stocke quel organe est demandé
    if (mess2.type_malade == 1) {
        Tcr[mess2.num_malade].valide      = 1;
        Tcr[mess2.num_malade].num_organe = mess2.num_organe;
        printf("[Donneur] Commande critique enregistrée : malade=%d organe=%d\n",
               mess2.num_malade, mess2.num_organe);
        fflush(stdout);
    } else if (mess2.type_malade == 2) {
        Tncr[mess2.num_malade].valide      = 1;
        Tncr[mess2.num_malade].num_organe = mess2.num_organe;
        printf("[Donneur] Commande non critique enregistrée : malade=%d organe=%d\n",
               mess2.num_malade, mess2.num_organe);
        fflush(stdout);
    }
}

static int trouve(cellule_tab_t *T, int Nmalade, int Norgane)
{
    // renvoie vrai si la commande est valide et correspond au meme organe
    return (T[Nmalade].valide == 1 && T[Nmalade].num_organe == Norgane);
}

static void Deposer(int Tmalade, int Nmalade, int Norgane)
{
    // dépose un msg_impl dans la case shm->in du tampon circulaire
    int k = shm->in;
    shm->T[k].type_malade = Tmalade;
    shm->T[k].num_malade  = Nmalade;
    shm->T[k].num_organe  = Norgane;
    shm->in = (shm->in + 1) % N; // avance l'index d'écriture
}

void Donneur(void)
{
    msg_impl mess2;
    int i = 0;
    int nb_rep = 0;

    // initialisation
    memset(Tcr, 0, sizeof(Tcr));
    memset(Tncr, 0, sizeof(Tncr));
    srand(getpid() ^ time(NULL));

    do {
        /* Lire commandes du tube */
        if (i < M1 + M2) {
            ssize_t n = read(fd_tube, &mess2, sizeof(mess2));
            if (n == sizeof(mess2)) {
                enregistrer_cmd(mess2);
                i++;
            }
        }

        /* Générer organe aléatoire et vérifier */
        int Tmalade = rand() % 2 + 1; // 1 ou 2
        int Nmalade, Norgane;

        if (Tmalade == 1) { // Critique
            Nmalade = rand() % M1 + 1;
            Norgane = rand() % N1 + 1;

            printf("[Donneur] Génération critique : malade=%d organe=%d\n", Nmalade, Norgane);
            fflush(stdout);

            if (trouve(Tcr, Nmalade, Norgane)) {
                printf("[Donneur] Correspondance critique trouvée\n");
                fflush(stdout);

                sem_wait(&nvide);
                sem_wait(&mutex);

                Deposer(Tmalade, Nmalade, Norgane);
                shm->cpt++;

                sem_post(&mutex);

                nb_rep++;
                Tcr[Nmalade].valide = 0;

                printf("[Donneur] Organe critique déposé (nb_rep=%d/%d)\n", nb_rep, M1 + M2);
                fflush(stdout);
            }

        } else { // Non critique
            Nmalade = rand() % M2 + 1;
            Norgane = rand() % N2 + 1;

            printf("[Donneur] Génération non critique : malade=%d organe=%d\n", Nmalade, Norgane);
            fflush(stdout);

            if (trouve(Tncr, Nmalade, Norgane)) {
                printf("[Donneur] Correspondance non critique trouvée\n");
                fflush(stdout);

                sem_wait(&nvide);
                sem_wait(&mutex);

                Deposer(Tmalade, Nmalade, Norgane);
                shm->cpt++;

                sem_post(&mutex);

                nb_rep++;
                Tncr[Nmalade].valide = 0;

                printf("[Donneur] Organe non critique déposé (nb_rep=%d/%d)\n", nb_rep, M1 + M2);
                fflush(stdout);
            }
        }

        usleep(10000); // 10ms

    } while (nb_rep < M1 + M2);

    printf("[Donneur] Toutes les commandes ont été honorées.\n");
    fflush(stdout);
    exit(0);
}
/* =============================
    DESTRUCTION DES RESSOURCES
   ============================*/

void Detruire_semaphores(void)
{
    sem_destroy(&nvide);
    sem_destroy(&mutex);
}

void Detruire_files_messages(void)
{
    // Suppression des files System V (IPC_RMID)
    msgctl(Qcr, IPC_RMID, NULL);
    msgctl(Qncr, IPC_RMID, NULL);
    msgctl(Qimp, IPC_RMID, NULL);
}

void Detruire_tampon(shm_t *s)
{
    munmap(s, sizeof(shm_t));
}

void Detruire_tube(int tube)
{
    close(tube);
    unlink("/tmp/tube_chir_donneur");
}

/* =============================
    MAIN
   ============================*/

int main(void)
{
    Creer_et_initialiser_semaphores();
    Creer_files_messages(); // Utilise System V msgget
    Creer_et_attacher_tampon(&shm);
    Creer_tube(&fd_tube);

    // Création des processus : MaladeCr, MaladeNCr, Chirurgien, Donneur
    printf("[MAIN] Démarrage des processus.\n");

    pid_t id;
    id = fork(); if (id == 0) MaladeCr();
    id = fork(); if (id == 0) MaladeNCr();
    id = fork(); if (id == 0) Chirurgien(); // Utilise System V      msgrcv/msgsnd dans sa boucle
    id = fork(); if (id == 0) Donneur();

    // Le père attend la fin des 4 fils
    for (int i = 0; i < 4; i++) wait(NULL);

    Detruire_semaphores();
    Detruire_files_messages(); // Utilise System V msgctl
    Detruire_tampon(shm);
    Detruire_tube(fd_tube);

    printf("\n Programme terminé avec succès.\n");

    return 0;
}

