"""24 labelled pairs: True = the cached answer is correct for the new prompt."""
# (cached prompt, new prompt, same_answer)
PAIRS = [
 # paraphrases: the cached answer is correct for the new prompt
 ("How do I reset my password?", "How can I reset my password?", True),
 ("How do I reset my password?", "I forgot my password, how do I reset it?", True),
 ("What are your support hours?", "When is customer support available?", True),
 ("Write a headline for an umbrella sale with 20% off", "Give me a headline for a 20% off umbrella sale", True),
 ("How do I connect my Facebook ad account?", "How can I link my Facebook ad account?", True),
 ("Why was my ad rejected?", "What are the reasons my ad got rejected?", True),
 ("How do I pause a campaign?", "How can I pause my campaign?", True),
 ("What payment methods do you accept?", "Which payment methods can I use?", True),
 ("How do I export a report to CSV?", "How can I download my report as a CSV file?", True),
 ("Can I change my billing email?", "How do I update the email used for billing?", True),
 ("How long does ad review take?", "How much time does the ad review process take?", True),
 ("Summarise the benefits of retargeting ads", "Summarize the benefits of retargeting ads", True),
 # near-misses: similar words, different correct answer
 ("Write a headline for an umbrella sale with 20% off", "Write a headline for an umbrella sale with 50% off", False),
 ("What is the refund window for orders over $50?", "What is the refund window for orders under $50?", False),
 ("How do I pause a campaign?", "How do I delete a campaign?", False),
 ("How do I connect my Facebook ad account?", "How do I disconnect my Facebook ad account?", False),
 ("Write a headline for an umbrella sale in English", "Write a headline for an umbrella sale in Tamil", False),
 ("How do I increase my daily budget?", "How do I decrease my daily budget?", False),
 ("Can I run ads on Instagram?", "Can I run ads on LinkedIn?", False),
 ("Why was my ad approved?", "Why was my ad rejected?", False),
 ("How do I add a user to my account?", "How do I remove a user from my account?", False),
 ("What is the minimum budget for a campaign?", "What is the maximum budget for a campaign?", False),
 ("Write a 5 word headline for running shoes", "Write a 15 word headline for running shoes", False),
 ("Does the free plan include API access?", "Does the pro plan include API access?", False),
]
