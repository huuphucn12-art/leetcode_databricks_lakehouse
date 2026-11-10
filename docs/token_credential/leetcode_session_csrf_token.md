# How to Get `LEETCODE_SESSION` and `LEETCODE_CSRF_TOKEN`

These values are authentication cookies for your LeetCode account. Retrieve them in your browser after signing in to **your own account**.

## Get the cookies in Chrome or Microsoft Edge

1. Open `https://leetcode.com/` and sign in to your LeetCode account.
2. Open Developer Tools with `F12` or `Ctrl+Shift+I`.
3. Select the **Application** tab (Chrome) or **Storage** tab (Edge).
   - If the tab is not visible, select the `»` button in the Developer Tools tab bar.
4. Under **Storage**, open **Cookies** and select `https://leetcode.com`.
5. Find these two cookies in the list:
   - `LEETCODE_SESSION`: copy the value in the **Value** column.
   - `csrftoken`: copy the value in the **Value** column. Use this value for the `LEETCODE_CSRF_TOKEN` variable.
6. Copy each cookie value as-is; do not include the cookie name or add quotation marks to the value.

## Save the values in `.env`

In the project root, add the values to `.env`:

```dotenv
LEETCODE_CSRF_TOKEN="your-csrftoken-value"
LEETCODE_SESSION="your-LEETCODE_SESSION-value"
```

These are example placeholders only. Do not put real cookies in documentation, source code, screenshots, or shared messages.

## Security

- These cookies may provide access to your LeetCode account. Do not share them with others or paste them into GitHub.
- Do not commit `.env`; this project excludes the file from Git. Before committing, check Git status to make sure `.env` is not listed as a change.
- If you shared or exposed a cookie, sign out of LeetCode to end that session, then sign in again. If you still suspect unauthorized account access, follow LeetCode's account security recommendations.
- Cookies can expire. If the pipeline reports an authentication error, sign in again and retrieve the current values.
