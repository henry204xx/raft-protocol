import { EventEmitter } from 'events';

export class RaftTimers extends EventEmitter{
    private heartbeatTimer: NodeJS.Timeout | null = null
    private electionTimer: NodeJS.Timeout | null = null

    private heartbeatInterval : number;
    private electionTimeoutMin : number;
    private electionTimeoutMax : number;

    constructor(
        heartbeatInterval: number, 
        electionTimeoutMin : number,
        electionTimeoutMax : number
    ){

        super();
        this.heartbeatInterval = heartbeatInterval;
        this.electionTimeoutMin = electionTimeoutMin;
        this.electionTimeoutMax = electionTimeoutMax;
    }

    // leader only
    startHeartbeat(){
        this.stopHeartbeat();
        this.heartbeatTimer = setInterval(() => {
            this.emit('heartbeat')
        }, this.heartbeatInterval);
    }

    stopHeartbeat(){
        if(this.heartbeatTimer){
            clearInterval(this.heartbeatTimer);
            this.heartbeatTimer = null;
        }
    }


    stopElectionTimeout(){
        if (this.electionTimer){
            clearTimeout(this.electionTimer);
            this.electionTimer = null;
        }
    }

    private randomElectionTimeout(): number{
        return Math.floor(
            Math.random() * (this.electionTimeoutMax - this.electionTimeoutMin) + this.electionTimeoutMin
        );
    }

    resetElectionTimeout(){
        this.stopElectionTimeout();
        const timeout = this.randomElectionTimeout();
        this.electionTimer = setTimeout(() => {
           this.emit('electionTimeout');
        }, timeout);       
    }

    stopAll(){
        this.stopHeartbeat();
        this.stopElectionTimeout();
    }

}