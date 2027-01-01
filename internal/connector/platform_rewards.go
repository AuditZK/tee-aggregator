package connector

// What a platform gives away is capital, booked like a deposit, and like a
// withdrawal when it is taken back: airdrops, welcome and contest bonuses,
// gifts, commissions on other people's trading. What the account's own trading
// or holdings earn stays performance: fee rebates, funding, interest, staking.
//
// The history rebuilder holds the same lists: the two meet on every
// reconstructed day.

// binanceRewardIncomeTypes are futures income rows. REFERRAL_KICKBACK is the
// referrer's commission; COMMISSION_REBATE and API_REBATE return the account's
// own fees.
var binanceRewardIncomeTypes = []string{"WELCOME_BONUS", "CONTEST_REWARD", "REFERRAL_KICKBACK"}

// bybitRewardTypes are transaction-log rows. FEE_REFUND returns the account's
// own fees.
var bybitRewardTypes = []string{"AIRDROP", "BONUS", "BONUS_RECOLLECT", "BONUS_TRANSFER_IN", "BONUS_TRANSFER_OUT"}

// bitgetSpotRewardTypes are spot-bill businessTypes. The futures ones are in
// bitgetFutExternalTransfers.
var bitgetSpotRewardTypes = map[string]bool{
	"airdrop_rewards": true, "vip_airdrop_reward": true, "activity_grant": true,
	"rebate_rewards": true, "channel_invite_reward": true,
	"usdt_contract_rewards": true, "mix_contract_rewards": true,
	"red_packet_income": true, "red_packet_expense": true,
	"cash_coupon_activity_user_in": true,
}

// kucoinRewardBizTypes are ledger kinds, normalised by kucoinBizKey.
var kucoinRewardBizTypes = map[string]bool{
	"KUCOINBONUS": true, "REFERRALBONUS": true, "REWARDS": true, "OTHERREWARDS": true,
	"AIRDROPFORK": true, "SENDREDENVELOPE": true, "OPENREDENVELOPE": true,
}

// bitstampReferralReward is a ledger type; 27, the staking reward, is not one.
const bitstampReferralReward = "32"
