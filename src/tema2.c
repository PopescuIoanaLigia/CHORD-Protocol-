/************************************************************
 * Algoritmi Paraleli și Distribuiți
 * Protocolul CHORD în MPI
 *
 * In proiect se implementeaza:
 *   1. build_finger_table() - construirea finger table CHORD
 *   2. closest_preceding_finger() - rutarea logaritmică
 *   3. handle_lookup_request() - logica de lookup distribuit
 *   4. inițierea lookup-urilor locale
 *   5. service-loop-ul distribuit
 *   - citirea inputului
 *   - formarea inelului CHORD static
 *   - maparea ID -> rank
 *   - structurile de date CHORD
 *   - primitive pentru succesor, predecesor, ID-uri globale

 ************************************************************/

#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define M 4 // 2^m = 16 ID-uri posibile
#define RING_SIZE 16
#define MAX_NODES 32
#define MAX_PATH 32

/************************************************************
 * Structuri CHORD
 ************************************************************/
typedef struct {
    int start;              // start[i] = (id + 2^i) mod 2^m
    int node;               // finger[i] = succesor(start)
} Finger;

typedef struct {
    int id;                 // ID CHORD al nodului curent
    int successor;          // succesorul în inel
    int predecessor;        // predecesorul în inel
    Finger finger[M];       // finger table-ul (de completat de voi)
} NodeState;

typedef struct {
    int initiator_id;       // cine a inițiat lookup-ul
    int current_id;         // nodul care procesează mesajul
    int key;                // cheia căutată
    int path[MAX_PATH];     // traseul lookup-ului
    int path_len;           // lungimea traseului
} LookupMsg;

/************************************************************
 * Tag-uri mesaje MPI
 ************************************************************/
enum {
    TAG_LOOKUP_REQ = 1,
    TAG_LOOKUP_REP,
    TAG_DONE
};

/************************************************************
 * Variabile globale utile
 ************************************************************/
int world_rank, world_size;  //world size = nr de noduri
NodeState self;

int all_ids[MAX_NODES];      // ID CHORD pentru fiecare rank
int id_to_rank[RING_SIZE];   // mapare inversă: CHORD ID -> MPI rank
int sorted_ids[MAX_NODES];   // ID-uri sortate ale nodurilor din inel
int num_nodes;

/************************************************************
 * Funcții utile pentru interval circular CHORD
 ************************************************************/
int in_interval(int x, int start, int end) {
    if (start < end)
        return (x > start && x <= end);
    if (start > end)
        return (x > start || x <= end);
    return 1;   // intervalul acoperă tot cercul
}

/************************************************************
 * Construirea mapării rank -> id și id -> rank
 ************************************************************/
void build_id_maps() {
    for (int i = 0; i < RING_SIZE; i++)
        id_to_rank[i] = -1;

    for (int r = 0; r < world_size; r++) {
        int id = all_ids[r];
        if (id >= 0 && id < RING_SIZE)
            id_to_rank[id] = r;
    }
}

int rank_from_id(int id) {
    if (id < 0 || id >= RING_SIZE)
        return -1;
    return id_to_rank[id];
}

/************************************************************
 * Construirea inelului CHORD static
 ************************************************************/
int cmp_int(const void *a, const void *b) {
    return (*(int*)a - *(int*)b);
}

void build_global_ring() {
    num_nodes = world_size;

    for (int i = 0; i < num_nodes; i++)
        sorted_ids[i] = all_ids[i];

    qsort(sorted_ids, num_nodes, sizeof(int), cmp_int);

    for (int i = 0; i < num_nodes; i++) {
        int id = sorted_ids[i];
        int succ = sorted_ids[(i + 1) % num_nodes];
        int pred = sorted_ids[(i - 1 + num_nodes) % num_nodes];

        if (id == self.id) {
            self.successor = succ;
            self.predecessor = pred;
        }
    }
}

/************************************************************
 * Construirea finger table-ului 
 *
 *  Proiectul folosește o variantă STATICĂ a CHORD, iar succesorul unei
 *  poziții "start" se caută EXCLUSIV în lista nodurilor existente,
 *  nu în întreg spațiul 0..RING_SIZE-1 (așa cum ar fi în CHORD real).
 *
 *  find_successor_simple() caută succesorul lui start[i] în sorted_ids[],
 *  care conține DOAR nodurile existente.
 ************************************************************/
int find_successor_simple(int key) {
    for (int i = 0; i < num_nodes; i++)
        if (sorted_ids[i] >= key)
            return sorted_ids[i];
    return sorted_ids[0]; // wrap-around
}

void build_finger_table() {

    /******************************************************
     *
     * Atenție:
     *   - succesorul se caută doar în lista sorted_ids
     *   - inelul este static, deci finger table-ul este static
     ******************************************************/

    for(int i = 0; i < M; i++){
        int start = (self.id + (1 << i));
        start = start % 16;
        self.finger[i].start = start;

        int node = find_successor_simple(start);
        self.finger[i].node = node;
    }
}

/************************************************************
 * closest_preceding_finger
 *
 *  Această funcție returnează cel mai "mare" finger care
 *  se află strict în intervalul CHORD (self.id, key).
 *
 * Atenție:
 *    – Intervalul este unul circular și DESCHIS la self.id.
 *    – Finger-ul ales trebuie să ducă lookup-ul mai aproape
 *      de key în mod real.
 *    – Alegerea unui finger care nu produce progres (de ex.
 *      care se întoarce la self.id) poate duce la cicluri
 *      infinite și blocarea rutării.
 *
 *  Dacă niciun finger nu se potrivește, întoarce succesorul.
 ************************************************************/
int closest_preceding_finger(int key) {

    for(int i = M-1; i >= 0; i--){
        if( in_interval(self.finger[i].node, self.id, key) && self.finger[i].node != self.id){
            return self.finger[i].node;
        }
    }
    return self.successor;   // fallback
}

/************************************************************
 * handle_lookup_request
 *
 *   Aceasta este funcția esențială pentru rutare distribuită.
 *   Pașii corecți CHORD:
 *
 *   1. Adăugă self.id în path.
 *   2. Dacă succesorul nostru este responsabil de key:
 *           - adăugă succesorul în path
 *           - trimite TAG_LOOKUP_REP către inițiator
 *   3. Altfel:
 *           - next = closest_preceding_finger(key)
 *           - trimite TAG_LOOKUP_REQ către closest_preceding_finger
 *
 ************************************************************/
void handle_lookup_request(LookupMsg *msg) {
    // if (msg->path_len >= MAX_PATH) {
    //     fprintf(stderr,"ERROR: path overflow at node %d for key %d\n",self.id, msg->key);
    //     fflush(stderr);
    //     return;
    // }
    //DEBUG line to detect cycles
    //for (int i = 0; i < msg->path_len; i++) {
    //     if (msg->path[i] == self.id) {
    //         fprintf(stderr,"CYCLE DETECTED at node %d for key %d\n",self.id, msg->key);fflush(stderr);
    //         return;
    //     }
    // }

    msg->path[msg->path_len] = self.id;
    msg->path_len++;
    if (msg->key == self.id) {
        int dest = id_to_rank[msg->initiator_id];
        MPI_Send(msg, sizeof(LookupMsg), MPI_BYTE,
                 dest, TAG_LOOKUP_REP, MPI_COMM_WORLD);
        return;
    }
    if(in_interval(msg->key, self.id, self.successor) && msg->key != self.id){
        if (msg->path_len < MAX_PATH){
            msg->path[msg->path_len] = self.successor;
            msg->path_len++;
        }
        // DEBUG line to show where a key is found
        // fprintf(stderr,"DEBUG: node %d RESOLVES key %d via succ %d\n",self.id, msg->key, self.successor);fflush(stderr);

        MPI_Send(msg, sizeof(LookupMsg), MPI_BYTE, id_to_rank[msg->initiator_id], TAG_LOOKUP_REP, MPI_COMM_WORLD);
    }
    else{
        int next_rank = id_to_rank[closest_preceding_finger(msg->key)];
        MPI_Send(msg, sizeof(LookupMsg), MPI_BYTE, next_rank, TAG_LOOKUP_REQ, MPI_COMM_WORLD);
    }
}

int main(int argc, char **argv) {

    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &world_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &world_size);

    /******************************************************
     * Citire input
     ******************************************************/
    char fname[32];
    sprintf(fname, "in%d.txt", world_rank);
    FILE *f = fopen(fname, "r");
    if (!f) {
        fprintf(stderr, "Rank %d: cannot open %s\n", world_rank, fname);
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    int nr_lookups;
    fscanf(f, "%d", &self.id);
    fscanf(f, "%d", &nr_lookups);

    int *lookups = malloc(nr_lookups * sizeof(int));
    for (int i = 0; i < nr_lookups; i++)
        fscanf(f, "%d", &lookups[i]);
    fclose(f);

    /******************************************************
     * Distribuirea ID-urilor tuturor nodurilor
     ******************************************************/
    MPI_Allgather(&self.id, 1, MPI_INT,
                  all_ids, 1, MPI_INT,
                  MPI_COMM_WORLD);

    build_id_maps();
    build_global_ring();
    build_finger_table();

    MPI_Barrier(MPI_COMM_WORLD);

    /************************************************************
     * inițierea lookup-urilor locale:
     *
     *    Pentru fiecare valoare Key citită din input:
     *       - construiește LookupMsg
     *       - trimite un mesaj de tip TAG_LOOKUP_REQ către propriul rank
     ************************************************************/

    
    for(int i = 0; i < nr_lookups; i++){
        LookupMsg msg;
        msg.initiator_id = self.id;
        msg.current_id = -1;
        msg.key = lookups[i];
        msg.path_len = 0;

        MPI_Send(&msg, sizeof(LookupMsg), MPI_BYTE, id_to_rank[self.id], TAG_LOOKUP_REQ, MPI_COMM_WORLD);
    }
    

    free(lookups);

    /************************************************************
     * service-loop distribuit:
     *
     *    Scop:
     *       - primește mesaje cu MPI_Recv()
     *       - procesează TAG_LOOKUP_REQ → handle_lookup_request()
     *       - procesează TAG_LOOKUP_REP → afișare + countdown local
     *       - trimite TAG_DONE tuturor când ați terminat
     *       - oprește loop-ul doar când primește DONE de la toate nodurile
     ************************************************************/

    int local_searched_keys = 0;
    int tag_done_received = 0;
    int sent = 0;
    while(tag_done_received < world_size){
        MPI_Status status;
        LookupMsg msg;
        MPI_Recv(&msg, sizeof(LookupMsg), MPI_BYTE, MPI_ANY_SOURCE, MPI_ANY_TAG , MPI_COMM_WORLD, &status);
        if( status.MPI_TAG == TAG_LOOKUP_REQ ){
            // Debug line to SHOW JUMPING between nodes
            // fprintf(stderr,"DEBUG: node %d handling key %d, succ=%d, next=%d\n",self.id, msg.key, self.successor,closest_preceding_finger(msg.key));fflush(stderr);
            handle_lookup_request(&msg);
        }
        else if( status.MPI_TAG == TAG_LOOKUP_REP ){
            local_searched_keys++;
            printf("Lookup %d: %d", msg.key, msg.path[0]);
            fflush(stdout);
            for(int i = 1; i < msg.path_len; i++){
                printf(" -> %d", msg.path[i]);
                fflush(stdout);
            }
            printf("\n");
            fflush(stdout);
        }
        else if( status.MPI_TAG == TAG_DONE ){
            tag_done_received++;
        }
        if( tag_done_received == world_size ){
            break;
        }
        if( local_searched_keys == nr_lookups && (!sent) ){
            for(int i = 0; i < world_size; i++){
                MPI_Send(NULL, 0, MPI_BYTE, i, TAG_DONE, MPI_COMM_WORLD);
            }
            sent = 1;
        }


    }
    MPI_Finalize();
    return 0;
}
